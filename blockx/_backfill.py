"""backfill_block_bundles — 按 bundle 区间批量提交 blockX task。

P0 范围：trigger 表 = block table，目标表 = block table。

策略（见 docs/block_bundle/block_bundle文档.md SDK 设计）：
  1. 逐 bundle 用 template.for_bundle(n) 实例化 BlockBundleCallConfig + Handler；
  2. ThreadPoolExecutor 滑动并发提交（默认 10 in-flight），每个 bundle 失败重试默认 2 次；
  3. 全部完成后返回 BackfillSummary，汇报失败情况。

Phase 1：bundleBucket 恒指 trigger 表的 S3 副本，不走 spark 预处理；operator 若传则
原样透传到 config（后端 duckdb-go 处理小规模），阈值/spark 决策见 Phase 2/3。
"""

import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import List, Optional

from blockx._task import TaskBuilder

DEFAULT_CONCURRENCY = 10
DEFAULT_RETRY = 2
DEFAULT_SPARK_THRESHOLD = 1000  # bundle 数 >= 此值 且有 operator 时，走 spark 预过滤
MAX_FAILURE_DETAIL_LINES = 5


def _default_progress(done: int, total: int, bundle_id: int, ok: bool) -> None:
    """默认进度：约每 1%（至少每个）打一行到 stdout。

    用换行而非 \\r —— notebook 输出单元对 \\r 覆盖支持不一致，逐行更稳。最多 ~100 行。
    """
    step = max(1, total // 100)
    if done == total or done % step == 0:
        print(f"[backfill] 已完成 {done}/{total} bundle", flush=True)


def _config_has_operator(config) -> bool:
    """模板里任一 trigger source 带了 operator（过滤条件）。"""
    sources = getattr(config, "triggerSources", None) or []
    return any(isinstance(s, dict) and s.get("operator") for s in sources)


def _resolve_spark_runner(spark_runner):
    """Phase 2 spark 提交器：显式传入优先，否则懒导入 blockx.spark_submit（item B）。"""
    if spark_runner is not None:
        return spark_runner
    try:
        from blockx._internal.spark_submit import run_spark_filter
    except ModuleNotFoundError as e:
        raise RuntimeError(
            "bundle 数 >= spark_threshold 且有 operator，需要 spark 预过滤，但 Phase 2 "
            "集群提交（blockx/_internal/spark_submit.py）尚未接入；可显式传 spark_runner=… 注入。"
        ) from e
    return run_spark_filter


@dataclass
class BackfillFailure:
    """单个 bundle 的失败明细。"""

    bundle_id: int
    code: str
    message: str = ""

    def __str__(self) -> str:
        msg = f": {self.message}" if self.message else ""
        return f"bundle {self.bundle_id}: {self.code}{msg}"


@dataclass
class BackfillSummary:
    """backfill_block_bundles 的汇总结果。"""

    total: int = 0
    succeeded: int = 0
    failed: int = 0
    failed_bundles: List[int] = field(default_factory=list)
    failure_codes: Counter = field(default_factory=Counter)
    failure_details: List[BackfillFailure] = field(default_factory=list)
    wall_seconds: float = 0.0

    @property
    def ok(self) -> bool:
        return self.failed == 0

    def __str__(self) -> str:
        rate = (100.0 * self.failed / self.total) if self.total else 0.0
        lines = [
            "=" * 56,
            f"[backfill] bundles={self.total}  wall={self.wall_seconds:.1f}s",
            f"  成功 / 失败 = {self.succeeded} / {self.failed}  (失败率 {rate:.1f}%)",
        ]
        if self.failed:
            lines.append(f"  失败码分布  = {dict(self.failure_codes)}")
            shown = self.failed_bundles[:20]
            more = "" if len(self.failed_bundles) <= 20 else f" ...(+{len(self.failed_bundles) - 20})"
            lines.append(f"  失败 bundle = {shown}{more}")
            if self.failure_details:
                lines.append("  失败详情样例:")
                for detail in self.failure_details[:MAX_FAILURE_DETAIL_LINES]:
                    lines.append(f"    - {detail}")
                if len(self.failure_details) > MAX_FAILURE_DETAIL_LINES:
                    lines.append(
                        f"    ...(+{len(self.failure_details) - MAX_FAILURE_DETAIL_LINES})"
                    )
        lines.append("=" * 56)
        return "\n".join(lines)


def _run_one(bundle_id, config, handler, resolver, retry, timeout):
    """解析 + 提交单个 bundle，失败重试至多 retry 次。返回 (bundle_id, ok, failure_code)。

    每次尝试：config.for_bundle(n) 经 resolver 把 trigger 表解析成该 bundle 的具体
    parquet 文件路径（iceberg），再重建 Task（拿新 task_id）submit，避免重试复用同一 id。
    解析放进 worker 线程，让多 bundle 的 iceberg 解析也并发。
    """
    last_code = "UNKNOWN"
    last_message = ""
    for _ in range(retry + 1):
        try:
            call_config = config.for_bundle(bundle_id, resolver=resolver)
            result_handler = handler.for_bundle(bundle_id)
            task = TaskBuilder.build(call_config=call_config, handler=result_handler)
            result = task.submit(timeout=timeout)
            if bool(result.task_result.success):
                return (bundle_id, True, None, "")
            last_code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
            last_message = (
                getattr(result.task_result, "failure_message", "")
                or getattr(result.task_result, "message", "")
                or ""
            )
        except Exception as e:  # noqa: BLE001 —— 解析/提交任意异常都计入失败码，继续重试
            last_code = f"EXC:{type(e).__name__}"
            last_message = str(e)
    return (bundle_id, False, last_code, last_message)


def backfill_block_bundles(
    start_bundle_id: int,
    end_bundle_id: int,
    config,
    handler,
    *,
    concurrency: int = DEFAULT_CONCURRENCY,
    retry: int = DEFAULT_RETRY,
    timeout: Optional[float] = None,
    resolver=None,
    spark_threshold: int = DEFAULT_SPARK_THRESHOLD,
    spark_runner=None,
    progress=None,
) -> BackfillSummary:
    """对 [start_bundle_id, end_bundle_id]（闭区间）每个 bundle 提交一个 blockX task。

    Args:
        start_bundle_id / end_bundle_id: bundle 区间，闭区间。
        config:  BlockBundleCallConfigTemplate（无 number），逐 bundle for_bundle(n)。
        handler: BlockBundleWriteResultHandlerTemplate（无 number），逐 bundle for_bundle(n)。
        concurrency: 滑动并发 in-flight task 数（默认 10）。
        retry:   单 bundle 失败重试次数（默认 2，即最多尝试 3 次）。
        timeout: 单 task 在 worker 上的执行上限（秒）→ TaskInput.task_timeout_ms，由 worker
                  enforce（到点 kill、返回 TIMED_OUT）；None 用 worker 默认。注意：这不是客户端等待时长。
                  上限受 worker maxTaskTimeoutMs 限制（当前部署 8h），超限被 worker 拒（InvalidArgument）。
        resolver: resolver(table_name, number) -> bundleBucket(完整文件路径)；
                  None 时用 blockx._internal.io.resolve_bundle_file（连 Glue iceberg 解析）。
        spark_threshold: bundle 数阈值（默认 1000）。bundle 数 >= 此值 **且** config 带
                  operator 时，先用 spark 预过滤（Phase 2）；否则一律走 Phase 1（iceberg
                  解析 + operator 透传给后端 duckdb-go）。测试时可设小值强制走 spark 路径。
        spark_runner: Phase 2 spark 提交器，签名 (config, start, end, *, timeout) ->
                  (config_for_submit, resolver)：config_for_submit 是 operator 已剥离的模板，
                  resolver 把被过滤的表映射到 spark 输出文件 / "NO_BUNDLE_FILE"。None 时懒导入
                  blockx.spark_submit.run_spark_filter。
        progress: 进度回调。大区间（成百上千 bundle）回填耗时长，默认会打印进度避免“干等”：
                  - None（默认）：打印简明进度到 stdout —— spark 预过滤阶段标记 + 每完成约 1%
                    的 bundle 计数；spark job 状态另由 spark_submit 打到 stdout。
                  - callable：每个 bundle 完成时调用 progress(done, total, bundle_id, ok)，
                    自行决定如何显示（此时不打默认 bundle 进度行）。
                  - 想静默：传 progress=lambda *a: None。

    Returns:
        BackfillSummary：成功/失败计数、失败 bundle 列表、失败码分布、墙钟耗时。
    """
    if end_bundle_id < start_bundle_id:
        raise ValueError(
            f"end_bundle_id({end_bundle_id}) < start_bundle_id({start_bundle_id})"
        )
    if concurrency < 1:
        raise ValueError(f"concurrency 必须 >= 1，收到 {concurrency}")

    on_progress = _default_progress if progress is None else progress
    bundle_count = end_bundle_id - start_bundle_id + 1
    # Phase 2 决策：bundle 数过阈值 + 有 operator → spark 预过滤，结果换进 config/resolver。
    # spark job 失败 → runner 抛 RuntimeError，整批 abort（不进 per-bundle 重试）。
    cleanup = None
    if _config_has_operator(config) and bundle_count >= spark_threshold:
        if progress is None:
            print(
                f"[backfill] spark 预过滤 {bundle_count} 个 bundle"
                f"（{start_bundle_id}-{end_bundle_id}），提交 EMR job 并等待完成…",
                flush=True,
            )
        runner = _resolve_spark_runner(spark_runner)
        # 不复用 per-task 的 timeout —— 它是给单 bundle task.submit 的（几十秒级），若拿去当
        # spark job 等待上限会把 EMR 过滤 job（分钟级）误 cancel。spark 用自己的内置默认。
        new_config, new_resolver = runner(
            config, start_bundle_id, end_bundle_id
        )
        config = new_config
        if new_resolver is not None:  # None = operator 里没有可下推的过滤，照旧
            resolver = new_resolver
            cleanup = getattr(new_resolver, "cleanup", None)

    bundle_ids = list(range(start_bundle_id, end_bundle_id + 1))
    summary = BackfillSummary(total=len(bundle_ids))

    t0 = time.monotonic()
    try:
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futs = [
                pool.submit(_run_one, n, config, handler, resolver, retry, timeout)
                for n in bundle_ids
            ]
            done = 0
            for fut in as_completed(futs):
                bundle_id, ok, code, message = fut.result()
                if ok:
                    summary.succeeded += 1
                else:
                    summary.failed += 1
                    summary.failed_bundles.append(bundle_id)
                    summary.failure_codes[code] += 1
                    summary.failure_details.append(
                        BackfillFailure(bundle_id, code, message)
                    )
                done += 1
                if on_progress is not None:
                    try:
                        on_progress(done, summary.total, bundle_id, ok)
                    except Exception:  # noqa: BLE001 —— 进度回调异常不影响回填
                        pass
    finally:
        # spark staging 目录在全部 task 提交完后即可删（lifecycle 1 天兜底崩溃情形）
        if cleanup is not None:
            try:
                cleanup()
            except Exception:  # noqa: BLE001 —— 清理失败不影响回填结果，有 lifecycle 兜底
                pass

    summary.wall_seconds = time.monotonic() - t0
    summary.failed_bundles.sort()
    summary.failure_details.sort(key=lambda d: d.bundle_id)
    return summary
