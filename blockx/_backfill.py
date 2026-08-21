"""backfill_block_bundles — 按 bundle 区间批量提交 blockX task。

P0 范围：trigger 表 = block table，目标表 = block table。

策略（见 docs/block_bundle/block_bundle文档.md SDK 设计）：
  1. 逐 bundle 用 template.for_bundle(n) 实例化 BlockBundleCallConfig + 写表 handler；
  2. 一个 bundle 一个协程并发提交（见 blockx/_async_engine.py），每个 bundle 失败重试默认
     2 次；并发多高由后端还给不给得出 slot 决定，客户端不设上限；
  3. 全部完成后返回 BackfillSummary，汇报失败情况。

config 只报 tableId + bundle 号，数据文件由后端自己找（见 blockx/_call_config.py），
所以回填这一层已经**没有任何 IO**：提交前不再连 Glue 解析、也不再跑 spark 预过滤；
operator 若传则原样透传到 config，由后端 duckdb-go 过滤。
"""

import asyncio
import time
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from typing import List, Optional

from blockx._async_engine import map_submit
from blockx._bundle import bundle_height_range
from blockx._task import BLOCK_ONLY_HANDLERS, TaskBuilder, handler_proto_type

DEFAULT_RETRY = 2


def _fmt_duration(seconds: float) -> str:
    """秒 → 紧凑时长 1d2h3m4s。"""
    seconds = int(seconds)
    d, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f"{d}d")
    if h or d:
        parts.append(f"{h}h")
    if m or h or d:
        parts.append(f"{m}m")
    parts.append(f"{s}s")
    return "".join(parts)


class _DefaultProgress:
    """默认进度回调：约每 1%（至少每个 bundle）打一行，带 elapsed / 速率 / ETA / 预计完成时刻。

    每次 backfill_block_bundles 调用新建一个实例（构造时记开始时刻）；回调收到的 total 即本次
    回填的 bundle 总数，按「从开始到现在的平均速率」推算剩余耗时与完成时刻。用换行而非 \\r
    （notebook 对 \\r 覆盖支持不一，逐行更稳），最多 ~100 行。
    """

    def __init__(self):
        self._start = time.monotonic()

    def __call__(self, done: int, total: int, bundle_id: int, ok: bool) -> None:
        step = max(1, total // 100)
        if not (done == total or done % step == 0):
            return
        elapsed = time.monotonic() - self._start
        line = f"[backfill] {done}/{total} bundle"
        if done > 0 and elapsed > 0 and total > 0:
            rate = done / elapsed
            eta = (total - done) / rate
            finish = datetime.now() + timedelta(seconds=eta)
            line += (
                f" | {done / total * 100:.1f}%"
                f" | elapsed {_fmt_duration(elapsed)}"
                f" | ETA {_fmt_duration(eta)}"
                f" | finish ~{finish:%Y-%m-%d %H:%M:%S}"
                f" | ~{rate:.1f} bundle/s"
            )
        print(line, flush=True)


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
    written_rows: int = 0        # 实际落库总行数（各 bundle handler_result.written_rows 汇总）

    @property
    def ok(self) -> bool:
        return self.failed == 0

    def merge_retry(self, retry_summary) -> int:
        """把"重试本 summary 失败集合"的结果并回来，返回这一轮救回几个 bundle。

        约定 retry_summary 跑的**正是** self.failed_bundles 那一整份，所以剩余失败直接以
        retry_summary 为准（失败原因也换成最新一次的）。total 不动 —— 它是本次回填的规模，
        不因重试而变；succeeded / written_rows / wall_seconds 累加。
        """
        recovered = retry_summary.succeeded
        self.succeeded += recovered
        self.written_rows += retry_summary.written_rows
        self.wall_seconds += retry_summary.wall_seconds
        self.failed = retry_summary.failed
        self.failed_bundles = sorted(retry_summary.failed_bundles)
        self.failure_codes = Counter(retry_summary.failure_codes)
        self.failure_details = sorted(retry_summary.failure_details,
                                      key=lambda d: d.bundle_id)
        return recovered

    def __str__(self) -> str:
        rate = (100.0 * self.failed / self.total) if self.total else 0.0
        lines = [
            "=" * 56,
            f"[backfill] bundles={self.total}  wall={_fmt_duration(self.wall_seconds)}"
            + (f"  (~{self.total / self.wall_seconds:.1f} bundle/s)"
               if self.wall_seconds > 0 else ""),
            f"  已提交 / 提交失败 = {self.succeeded} / {self.failed}  (失败率 {rate:.1f}%)",
            f"  worker 报告写入行数 = {self.written_rows}",
        ]
        if self.failed:
            lines.append(f"  失败码分布  = {dict(self.failure_codes)}")
            lines.append(f"  失败 bundle = {self.failed_bundles}")
            if self.failure_details:
                lines.append("  失败详情:")
                for detail in self.failure_details:
                    lines.append(f"    - {detail}")
        lines.append("  ⚠ 「已提交」= worker 受理了这段活儿，不等于数据已经落表："
                     "写库是后台异步做的。")
        lines.append("    看真实进度：到前端 table 页面看目标表的 _write 表。")
        lines.append("=" * 56)
        return "\n".join(lines)


def _written_rows(result) -> int:
    """从 task 结果的 handler_result（写入 handler 的 payload）取实际落库行数，取不到按 0。"""
    hr = getattr(result, "handler_result", None)
    if isinstance(hr, dict):
        try:
            return int(hr.get("written_rows", 0) or 0)
        except (TypeError, ValueError):
            return 0
    return 0


async def _run_one(bundle_id, config, handler, retry, timeout, gate):
    """提交单个 bundle，失败重试至多 retry 次。返回 (bundle_id, ok, code, msg, written)。

    config.for_bundle(n) 只是往模板里填个 bundle 号（纯内存，不做 IO），所以整个协程从头到
    尾只有一次网络往返 = 提交 task。每次尝试重建 Task（拿新 task_id）submit，避免重试复用
    同一 id。
    """
    last_code = "UNKNOWN"
    last_message = ""
    call_config = config.for_bundle(bundle_id)
    for _ in range(retry + 1):
        try:
            result_handler = handler.for_bundle(bundle_id)
            task = TaskBuilder.build(call_config=call_config, handler=result_handler)
            # 集群由 Task.submit_async 按 config/handler 类型自动判定（BlockBundleCallConfig
            # → bundle 集群）；不显式传 cluster，见 blockx/_task.py _route_cluster。
            result = await task.submit_async(timeout=timeout, gate=gate)
            if bool(result.task_result.success):
                return (bundle_id, True, None, "", _written_rows(result))
            last_code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
            last_message = (
                getattr(result.task_result, "failure_message", "")
                or getattr(result.task_result, "message", "")
                or ""
            )
        except asyncio.CancelledError:   # 整段中止时别当成"这个 bundle 失败了"去重试
            raise
        except Exception as e:  # noqa: BLE001 —— 提交的任意异常都计入失败码，继续重试
            last_code = f"EXC:{type(e).__name__}"
            last_message = str(e)
    return (bundle_id, False, last_code, last_message, 0)


def _check_handler(handler):
    """回填固定跑在 bundle 集群，handler 必须是那边跑得起来的；不是就当场报错。

    否则要等 task 把一个 bundle 的 call 全算完，才在 writer 阶段收到 plugin not found
    / missing blockBundle，几百上千个 bundle 一起白烧。两种拦法：
      - ReturnValue：bundle 集群压根没注册这个 plugin；回填也不该用它（结果只回客户端不落库）。
      - 已经绑定单块的 BlockTableWriteHandler：它发出去的 config 带 block 不带 blockBundle，
        bundle 集群那套写入实现收不到 blockBundle 会拒。
    """
    handler_type = handler_proto_type(handler)
    if handler_type in BLOCK_ONLY_HANDLERS:
        raise ValueError(
            f"回填走 bundle 集群，不支持 {handler_type}（该集群的 worker 没注册这个 plugin）。"
            "回填请传写表 handler（BlockTableWriteHandler / NormalTableWriteHandler）；"
            "只想把结果取回客户端就别用回填，直接 TaskBuilder.build(...).submit() 单发 task。"
        )
    if getattr(handler, "block", None) is not None:
        raise ValueError(
            "回填传进来的 BlockTableWriteHandler 已经绑定了单块 block，bundle 集群按 bundle "
            "批量写、只认 blockBundle。请传不带 block 的模板："
            "BlockTableWriteHandler(targetTable=...)，回填会逐 bundle 调 for_bundle(n)。"
        )


def _check_concurrency(concurrency):
    """None → 不设上限（真实并发由后端 slot 反压决定）；<1 报错。返回归一化后的值。"""
    if concurrency is None:
        return None
    concurrency = int(concurrency)
    if concurrency < 1:
        raise ValueError(f"concurrency 必须 >= 1，收到 {concurrency}")
    return concurrency


def run_bundle_ids(
    bundle_ids,
    config,
    handler,
    *,
    concurrency: Optional[int] = None,
    retry: int = DEFAULT_RETRY,
    timeout: Optional[float] = None,
    progress=None,
    abort_if_first_fails: bool = False,
    retry_later: bool = False,
) -> BackfillSummary:
    """对**给定的一组** bundle id 各提交一个 task —— 不要求连续。

    `backfill_block_bundles` 是它的"连续区间"版（多做一道区间校验后调进来）；整段跑完后
    重试那几个零散的失败 bundle 也走这里。参数含义同 `backfill_block_bundles`，另有：

        retry_later: 只影响提示措辞——True 表示调用方跑完还会统一重试，失败那行会写明
                     "稍后统一重试"，免得用户看到 ✗ 以为已经定案。
    """
    bundle_ids = list(bundle_ids)
    _check_handler(handler)
    concurrency = _check_concurrency(concurrency)
    on_progress = _DefaultProgress() if progress is None else progress

    summary = BackfillSummary(total=len(bundle_ids))
    t0 = time.monotonic()

    first = bundle_ids[0] if bundle_ids else None

    async def _one(n, gate):
        # 第一个单元是"试跑"：它挂了就整段中止（abort_if_first_fails），所以不能被一次瞬时
        # 抖动误判成配置错误 —— 哪怕调用方传了 retry=0（失败留到最后统一重试），它也照旧
        # 当场重试。map_submit 先把第一件活儿单独跑完，这里的 n == first 就是那一件。
        r = max(retry, DEFAULT_RETRY) if (abort_if_first_fails and n == first) else retry
        return await _run_one(n, config, handler, r, timeout, gate)

    # 并发跑：一个 bundle 一个协程，不占线程；能同时跑多少由后端还给不给得出 slot 决定
    runs = map_submit(bundle_ids, _one, concurrency=concurrency, label="backfill")
    with closing(runs):
        done = 0
        for bundle_id, ok, code, message, written in runs:
            if not ok and done == 0 and abort_if_first_fails and len(bundle_ids) > 1:
                # 第一个就挂 = 多半是配置问题（函数不存在 / target 不可写 / 参数不对），
                # 后面几百上千个只会撞同一堵墙。map_submit 是先把第一件活儿单独跑完再铺开
                # 其余的，所以此刻其余的还没提交，停在这里代价最小。
                raise RuntimeError(
                    f"第一个 bundle（{bundle_id}）就失败了：{code}"
                    + (f" — {message}" if message else "")
                    + f"。多半是配置问题（函数不存在 / target 表不可写 / 入参不对），"
                      f"剩下 {len(bundle_ids) - 1} 个已停止提交。"
                      f"确认无误后重跑；要跳过这个检查传 abort_if_first_fails=False。"
                )
            if ok:
                summary.succeeded += 1
                summary.written_rows += written
            else:
                summary.failed += 1
                summary.failed_bundles.append(bundle_id)
                summary.failure_codes[code] += 1
                summary.failure_details.append(BackfillFailure(bundle_id, code, message))
                # 失败当场打出来，别让用户等整批跑完才知道哪挂了。结果是经队列回到调用
                # 线程后单点打印的，不会交错。末尾 summary 仍给全量汇总（分布 + 列表）。
                lo, hi = bundle_height_range(bundle_id)   # 报高度，用户才好直接重跑
                print(
                    f"[backfill] ✗ 高度 [{lo:,}, {hi:,}] 失败: {code}"
                    + (f" — {message}" if message else "")
                    + ("（先记下，整段跑完统一重试）" if retry_later else ""),
                    flush=True,
                )
            done += 1
            if on_progress is not None:
                try:
                    on_progress(done, summary.total, bundle_id, ok)
                except Exception:  # noqa: BLE001 —— 进度回调异常不影响回填
                    pass

    summary.wall_seconds = time.monotonic() - t0
    summary.failed_bundles.sort()
    summary.failure_details.sort(key=lambda d: d.bundle_id)
    return summary


def backfill_block_bundles(
    start_bundle_id: int,
    end_bundle_id: int,
    config,
    handler,
    *,
    concurrency: Optional[int] = None,  # DEPRECATED：见 docstring
    retry: int = DEFAULT_RETRY,
    timeout: Optional[float] = None,
    progress=None,
    abort_if_first_fails: bool = True,
    retry_later: bool = False,
) -> BackfillSummary:
    """对 [start_bundle_id, end_bundle_id]（闭区间）每个 bundle 提交一个 blockX task。

    Args:
        start_bundle_id / end_bundle_id: bundle 区间，闭区间。
        config:  BlockBundleCallConfigTemplate（无 number），逐 bundle for_bundle(n)。
        handler: 写块表传 BlockTableWriteHandler 模板（不带 block_bundle），逐 bundle
                  for_bundle(n)；写普通表传 NormalTableWriteHandler（for_bundle 返回自身）。
        concurrency: 【DEPRECATED，将来去掉】in-flight task 上限。**默认 None = 不设上限**：
                  一个 bundle 一个协程（不占线程），抢不到 slot（占满 / RESOURCE_EXHAUSTED）
                  就**无限退避**、不失败 —— 于是真实并发自动等于"后端此刻给得出的 slot 数"，
                  后端扩缩容就跟着涨落，不需要、也不该由用户设。
                  以前那个 200 天花板是**客户端线程/pid 额度**（一个在飞 task 一个线程），
                  改协程后不存在了，所以上限一并去掉。显式传值仍生效（当同时在飞的软上限），
                  但只会把你限得比后端能给的更少。
        retry:   单 bundle **当场**重试次数（默认 2，即最多尝试 3 次）。`pipe.backfill` 传 0
                  —— 它不在中途重试，而是整段跑完后把失败的统一扫两轮（见 Pipeline.backfill）。
        retry_later: 只影响提示措辞，见 run_bundle_ids。
        abort_if_first_fails: 第一个 bundle 重试后仍失败就整段中止（默认 True）。第一个就挂
                  基本是配置问题（函数不存在 / target 不可写 / 入参不对），让剩下几百上千个
                  去撞同一堵墙纯属浪费（还每个都重试）。传 False 恢复"收集失败继续跑"。
        timeout: 单 task 在 worker 上的执行上限（秒）→ TaskInput.task_timeout_ms，由 worker
                  enforce（到点 kill、返回 TIMED_OUT）；None 用 worker 默认。注意：这不是客户端等待时长。
                  上限受 worker maxTaskTimeoutMs 限制（当前部署 8h），超限被 worker 拒（InvalidArgument）。
        progress: 进度回调。大区间（成百上千 bundle）回填耗时长，默认会打印进度避免“干等”：
                  - None（默认）：打印进度到 stdout —— 每完成约 1% 打一行，带 elapsed / 速率 /
                    ETA / 预计完成时刻（_DefaultProgress）。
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
    _check_handler(handler)
    concurrency = _check_concurrency(concurrency)
    return run_bundle_ids(
        range(start_bundle_id, end_bundle_id + 1), config, handler,
        concurrency=concurrency, retry=retry, timeout=timeout, progress=progress,
        abort_if_first_fails=abort_if_first_fails, retry_later=retry_later,
    )
