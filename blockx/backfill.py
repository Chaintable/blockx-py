"""backfill_block_bundles — 按 bundle 区间批量提交 blockX task。

P0 范围：trigger 表 = block table，目标表 = block table。

策略（见 docs/block_bundle/block_bundle文档.md SDK 设计）：
  1. 逐 bundle 用 template.for_bundle(n) 实例化 BlockBundleCallConfig + Handler；
  2. ThreadPoolExecutor 滑动并发提交（默认 10 in-flight），每个 bundle 失败重试默认 2 次；
  3. 全部完成后返回 BackfillSummary，汇报失败情况。

Phase 1：bundleBucket 恒指 trigger 表的 S3 副本，不走 spark 预处理；operator 若传则
原样透传到 config（后端 duckdb-go 处理小规模），阈值/spark 决策见 Phase 2/3。
"""

import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import List, Optional

from blockx.task import TaskBuilder

DEFAULT_CONCURRENCY = 10
DEFAULT_RETRY = 2


@dataclass
class BackfillSummary:
    """backfill_block_bundles 的汇总结果。"""

    total: int = 0
    succeeded: int = 0
    failed: int = 0
    failed_bundles: List[int] = field(default_factory=list)
    failure_codes: Counter = field(default_factory=Counter)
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
        lines.append("=" * 56)
        return "\n".join(lines)


def _run_one(bundle_id, config, handler, resolver, retry, timeout):
    """解析 + 提交单个 bundle，失败重试至多 retry 次。返回 (bundle_id, ok, failure_code)。

    每次尝试：config.for_bundle(n) 经 resolver 把 trigger 表解析成该 bundle 的具体
    parquet 文件路径（iceberg），再重建 Task（拿新 task_id）submit，避免重试复用同一 id。
    解析放进 worker 线程，让多 bundle 的 iceberg 解析也并发。
    """
    last_code = "UNKNOWN"
    for _ in range(retry + 1):
        try:
            call_config = config.for_bundle(bundle_id, resolver=resolver)
            result_handler = handler.for_bundle(bundle_id)
            task = TaskBuilder.build(call_config=call_config, handler=result_handler)
            result = task.submit(timeout=timeout)
            if bool(result.task_result.success):
                return (bundle_id, True, None)
            last_code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
        except Exception as e:  # noqa: BLE001 —— 解析/提交任意异常都计入失败码，继续重试
            last_code = f"EXC:{type(e).__name__}"
    return (bundle_id, False, last_code)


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
) -> BackfillSummary:
    """对 [start_bundle_id, end_bundle_id]（闭区间）每个 bundle 提交一个 blockX task。

    Args:
        start_bundle_id / end_bundle_id: bundle 区间，闭区间。
        config:  BlockBundleCallConfigTemplate（无 number），逐 bundle for_bundle(n)。
        handler: BlockBundleWriteResultHandlerTemplate（无 number），逐 bundle for_bundle(n)。
        concurrency: 滑动并发 in-flight task 数（默认 10）。
        retry:   单 bundle 失败重试次数（默认 2，即最多尝试 3 次）。
        timeout: 单 task submit 超时（秒）；None 用底层默认。
        resolver: resolver(table_name, number) -> bundleBucket(完整文件路径)；
                  None 时用 blockx.iceberg.resolve_bundle_file（连 Glue iceberg 解析）。

    Returns:
        BackfillSummary：成功/失败计数、失败 bundle 列表、失败码分布、墙钟耗时。
    """
    if end_bundle_id < start_bundle_id:
        raise ValueError(
            f"end_bundle_id({end_bundle_id}) < start_bundle_id({start_bundle_id})"
        )
    if concurrency < 1:
        raise ValueError(f"concurrency 必须 >= 1，收到 {concurrency}")

    bundle_ids = list(range(start_bundle_id, end_bundle_id + 1))
    summary = BackfillSummary(total=len(bundle_ids))

    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futs = [
            pool.submit(_run_one, n, config, handler, resolver, retry, timeout)
            for n in bundle_ids
        ]
        for fut in as_completed(futs):
            bundle_id, ok, code = fut.result()
            if ok:
                summary.succeeded += 1
            else:
                summary.failed += 1
                summary.failed_bundles.append(bundle_id)
                summary.failure_codes[code] += 1

    summary.wall_seconds = time.monotonic() - t0
    summary.failed_bundles.sort()
    return summary
