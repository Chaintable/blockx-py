"""backfill_block_bundles — 按 bundle 区间批量提交 blockX task。

P0 范围：trigger 表 = block table，目标表 = block table。

策略（见 docs/block_bundle/block_bundle文档.md SDK 设计）：
  1. 逐 bundle 用 template.for_bundle(n) 实例化 BlockBundleCallConfig + Handler；
  2. 自管 worker 线程滑动并发提交（见 _map_concurrent；起不到那么多线程会自动降级），
     每个 bundle 失败重试默认 2 次；
  3. 全部完成后返回 BackfillSummary，汇报失败情况。

Phase 1：bundleBucket 恒指 trigger 表的 S3 副本，不走 spark 预处理；operator 若传则
原样透传到 config（后端 duckdb-go 处理小规模），阈值/spark 决策见 Phase 2/3。
"""

import os
import queue
import sys
import threading
import time
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from typing import List, Optional

from blockx._task import TaskBuilder

DEFAULT_CONCURRENCY = 10
DEFAULT_RETRY = 2
# 并发上限（默认 200）。**这是【本地线程/PID 上限】的策略闸门，不是 proxy 限制**——后端
# 确认"这不是 proxy api"：小 runtime 容器（vCPU=0.25）pids.max 满后再起线程会
# `RuntimeError: can't start new thread`（proxy gRPC 默认另有 ~100 stream/连接，但通常先撞线程）。
# 它只是【想要的】并发：真起不到这么多线程时 _map_concurrent 自动降到起得来的数量（见其注释），
# 不报错、不卡死——用户那层（Pipeline）根本不暴露并发，报错给他也没法处理。
# 真·拿掉这个上限 = SDK 改 grpc.asyncio 单线程异步（不起线程），不是 proxy 改动。
MAX_CONCURRENCY = int(os.environ.get("BLOCKX_MAX_CONCURRENCY", "200"))


RESERVED_PIDS = 32       # 给 gRPC 内部线程 / 运行时留的 pid 余量，绝不占满
THREADS_PER_VCPU = 16    # 每核允许的 worker 线程数（task 是 IO 等待型，但回调要抢 GIL）
STALL_WARN_S = 300       # 多久没有新完成就打一次诊断（卡住时不能一声不吭）

_degraded_seen = set()          # 已提示过的 (label, 实际并发)，避免每小批重复刷屏
_degraded_lock = threading.Lock()


def _read_int(path):
    """读 cgroup 里的一个整数；读不到 / 是 "max" → None。"""
    try:
        with open(path) as f:
            v = f.read().strip().split()[0]
        return None if v in ("max", "-1") else int(v)
    except Exception:  # noqa: BLE001 —— 没有 cgroup（本机跑）就是读不到，正常
        return None


def _pid_headroom():
    """容器还能再起多少进程/线程；读不到限制 → None。cgroup v2 优先，回退 v1。"""
    for limit_p, cur_p in (
        ("/sys/fs/cgroup/pids.max", "/sys/fs/cgroup/pids.current"),
        ("/sys/fs/cgroup/pids/pids.max", "/sys/fs/cgroup/pids/pids.current"),
    ):
        limit = _read_int(limit_p)
        if limit is not None:
            return max(0, limit - (_read_int(cur_p) or 0))
    return None


def _vcpu_quota():
    """容器的 CPU 配额（核数，可小于 1）；读不到 → None（不是 os.cpu_count，那是宿主机核数）。"""
    v2 = _read_int("/sys/fs/cgroup/cpu.max")   # 形如 "25000 100000"，第一段是 quota
    if v2 is not None:
        period = None
        try:
            with open("/sys/fs/cgroup/cpu.max") as f:
                parts = f.read().split()
            period = int(parts[1]) if len(parts) > 1 else None
        except Exception:  # noqa: BLE001
            period = None
        if period:
            return v2 / period
    quota = _read_int("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
    period = _read_int("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
    if quota and period:
        return quota / period
    return None


def _thread_budget(concurrency):
    """能安全起多少 worker 线程 —— 按【容器配额】算，而不是硬上 concurrency。

    小 runtime 容器（如 0.25 vCPU）里硬起 200 个线程会出两种**不报错**的故障，退避机制
    根本兜不住（它只兜 RPC 报错）：
      1. pid 配额被 worker 线程吃光 → gRPC 自己的 poller/callback 线程也起不来，
         RPC 机器转不动，调用就那么静静地挂着；
      2. 200 个线程在 0.25 核上抢 GIL，回调排队，慢到看着像卡死。
    所以按 pid 余量（留 RESERVED_PIDS）和 CPU 配额（每核 THREADS_PER_VCPU）取小，
    读不到配额（本机/无 cgroup）就按调用方给的来。
    """
    want = max(1, int(concurrency))
    caps = [want]
    free = _pid_headroom()
    if free is not None:
        caps.append(free - max(RESERVED_PIDS, free // 4))
    vcpu = _vcpu_quota()
    if vcpu:
        caps.append(int(round(vcpu * THREADS_PER_VCPU)))
    return max(1, min(caps))


def _stall_report(label, done, total, workers):
    """长时间没有新完成时，把各线程当前卡在哪儿摊出来（卡死不能一声不吭）。"""
    import traceback

    print(f"[{label}] ⚠ 已 {_fmt_duration(STALL_WARN_S)} 没有新的完成"
          f"（已完成 {done}/{total}，worker 线程 {workers} 个）。各线程当前位置：", flush=True)
    frames = sys._current_frames()
    spots = Counter()
    me = threading.get_ident()
    for t in threading.enumerate():
        frame = frames.get(t.ident)
        if frame is None or t.ident == me:   # 别把"正在打诊断的自己"也算进去
            continue
        top = traceback.extract_stack(frame)[-1]
        spots[f"{os.path.basename(top.filename)}:{top.lineno} {top.name}"] += 1
    for spot, n in spots.most_common(8):
        print(f"[{label}]   {n} 个线程 @ {spot}", flush=True)


def _warn_degraded(label, want, got):
    """线程起不够时提示一次（同一 label + 同一降级结果只说一遍）。

    调用方按小批循环调用 _map_concurrent（尾巴 block 每 300 块一批），逐批打会刷屏；
    但降到更低时值得再说一次，所以按结果去重而不是只说一次。
    """
    key = (label, got)
    with _degraded_lock:
        if key in _degraded_seen:
            return
        _degraded_seen.add(key)
    print(f"[{label}] 提示：运行环境能起的线程有限，同时处理数从 {want} 降到 {got}"
          f"（结果不受影响，只是慢一些）", flush=True)


def _map_concurrent(items, fn, concurrency, *, label="task"):
    """并发跑 `fn(item)`，按【完成顺序】yield 结果；线程起不够就用起得来的，绝不报错/卡死。

    为什么不用 ThreadPoolExecutor（这是踩过的坑）：
      1. `submit()` 是**先把任务塞进队列、再起线程**，起线程失败（小容器 pids.max 满→
         `RuntimeError: can't start new thread`）时，前面已提交的任务全在队列里；
      2. 池里的线程**非 daemon**，`shutdown(wait=False)` 也不取消队列里的任务，解释器退出时
         atexit 会 join 它们 → 进程卡死等所有排队 task 跑完（单 task 上限 8h）。
    这里自己管线程：先起线程再喂活，起不动就少起几个（最少 0 个 = 主线程串行），
    线程全是 daemon，提前退出时清空待办队列，卡死没有可乘之机。

    调用方 break / 抛异常时请用 contextlib.closing 包住本生成器，确保走到清理逻辑。
    """
    items = list(items)
    if not items:
        return

    # 先在主线程把第一件活儿跑完：让 gRPC 的连接和它自己的内部线程在 pid 还宽裕时建好。
    # 否则 worker 线程先把 pid 占满，gRPC 起不了内部线程，RPC 会静静地转不动（没有报错可退避）。
    yield fn(items[0])
    items = items[1:]
    if not items:
        return

    todo = queue.Queue()
    for it in items:
        todo.put(it)
    out = queue.Queue()
    stop = threading.Event()

    def _worker():
        while not stop.is_set():
            try:
                it = todo.get_nowait()
            except queue.Empty:
                return
            try:
                out.put((True, fn(it)))
            except BaseException as e:  # noqa: BLE001 —— fn 内部已兜常规异常；这里兜死角
                out.put((False, e))     # 交回主线程抛，别让 worker 静默死掉

    # 起多少线程：活儿数、调用方要的并发、容器配额（pid 余量 / CPU 配额）三者取小。
    # 别为 2 个 bundle 起 200 个线程，也别在 0.25 核的小容器里硬起 200 个（见 _thread_budget）。
    want = max(1, min(_thread_budget(concurrency), len(items)))
    if want < min(int(concurrency), len(items)):
        _warn_degraded(label, min(int(concurrency), len(items)), want)
    threads = []
    for _ in range(want):
        t = threading.Thread(target=_worker, name=f"blockx-{label}", daemon=True)
        try:
            t.start()
        except RuntimeError:
            break  # 本地线程/PID 上限：就用已经起来的这些，不往上报
        threads.append(t)

    if len(threads) < want:
        _warn_degraded(label, want, len(threads) or 1)  # 0 个 = 主线程自己跑

    try:
        if not threads:  # 一个线程都起不来 → 主线程串行跑完，慢但能出结果
            for it in items:
                yield fn(it)
            return
        for done in range(len(items)):
            while True:
                try:  # 带超时地等：卡住时打诊断而不是无声无息地挂着
                    ok, payload = out.get(timeout=STALL_WARN_S)
                    break
                except queue.Empty:
                    _stall_report(label, done, len(items), len(threads))
            if not ok:
                raise payload
            yield payload
    finally:
        stop.set()
        while True:  # 清空待办：调用方提前 break / 出错时，让 worker 尽快收工
            try:
                todo.get_nowait()
            except queue.Empty:
                break
        for t in threads:
            t.join(timeout=0.1)  # 在途 task 不等；daemon 线程不挡解释器退出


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
            "use_spark=True 且 config 带 operator，需要 spark 预过滤，但 Phase 2 集群提交"
            "（blockx/_internal/spark_submit.py）尚未接入；可显式传 spark_runner=… 注入。"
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
    written_rows: int = 0        # 实际落库总行数（各 bundle handler_result.written_rows 汇总）

    @property
    def ok(self) -> bool:
        return self.failed == 0

    def __str__(self) -> str:
        rate = (100.0 * self.failed / self.total) if self.total else 0.0
        lines = [
            "=" * 56,
            f"[backfill] bundles={self.total}  wall={_fmt_duration(self.wall_seconds)}"
            + (f"  (~{self.total / self.wall_seconds:.1f} bundle/s)"
               if self.wall_seconds > 0 else ""),
            f"  成功 / 失败 = {self.succeeded} / {self.failed}  (失败率 {rate:.1f}%)",
            f"  落库行数 = {self.written_rows}",
        ]
        if self.failed:
            lines.append(f"  失败码分布  = {dict(self.failure_codes)}")
            lines.append(f"  失败 bundle = {self.failed_bundles}")
            if self.failure_details:
                lines.append("  失败详情:")
                for detail in self.failure_details:
                    lines.append(f"    - {detail}")
        lines.append("=" * 56)
        return "\n".join(lines)


def _build_prefetch_resolver(config, start_bundle_id, end_bundle_id):
    """整段一次预解析每个 trigger 源表的 {bundle: file} map，返回带兜底的 resolver。

    map 命中 → 直接返回（内存查表，零 IO）；未命中（空 bundle / 非 bundle= 布局 / 预解析
    失败）→ 回退 resolve_bundle_file 逐 bundle 权威解析，语义与不预解析完全一致。
    """
    from blockx._internal.io import resolve_bundle_file, resolve_bundle_file_map

    sources = getattr(config, "triggerSources", None) or []
    maps = {}
    for s in sources:
        table = s.get("table") if isinstance(s, dict) else None
        tname = getattr(table, "name", table) if table is not None else ""
        if not tname or tname in maps:
            continue
        try:
            maps[tname] = resolve_bundle_file_map(tname, start_bundle_id, end_bundle_id)
        except Exception:  # noqa: BLE001 —— 预解析失败不致命：整表回退逐 bundle
            maps[tname] = None

    def resolver(table_name, number):
        mp = maps.get(table_name)
        if mp is not None and number in mp:
            return mp[number]
        return resolve_bundle_file(table_name, number)

    return resolver


def _written_rows(result) -> int:
    """从 task 结果的 handler_result（写入 handler 的 payload）取实际落库行数，取不到按 0。"""
    hr = getattr(result, "handler_result", None)
    if isinstance(hr, dict):
        try:
            return int(hr.get("written_rows", 0) or 0)
        except (TypeError, ValueError):
            return 0
    return 0


def _run_one(bundle_id, config, handler, resolver, retry, timeout):
    """解析 + 提交单个 bundle，失败重试至多 retry 次。返回 (bundle_id, ok, code, msg, written)。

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
            # 集群由 Task.submit 按 config/handler 类型自动判定（BlockBundleCallConfig →
            # bundle 集群）；不显式传 cluster，见 blockx/_task.py _route_cluster。
            result = task.submit(timeout=timeout)
            if bool(result.task_result.success):
                return (bundle_id, True, None, "", _written_rows(result))
            last_code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
            last_message = (
                getattr(result.task_result, "failure_message", "")
                or getattr(result.task_result, "message", "")
                or ""
            )
        except Exception as e:  # noqa: BLE001 —— 解析/提交任意异常都计入失败码，继续重试
            last_code = f"EXC:{type(e).__name__}"
            last_message = str(e)
    return (bundle_id, False, last_code, last_message, 0)


def backfill_block_bundles(
    start_bundle_id: int,
    end_bundle_id: int,
    config,
    handler,
    *,
    concurrency: Optional[int] = None,  # DEPRECATED：见 docstring
    retry: int = DEFAULT_RETRY,
    timeout: Optional[float] = None,
    resolver=None,
    use_spark: bool = False,
    spark_runner=None,
    prefetch_resolve: bool = True,
    progress=None,
) -> BackfillSummary:
    """对 [start_bundle_id, end_bundle_id]（闭区间）每个 bundle 提交一个 blockX task。

    Args:
        start_bundle_id / end_bundle_id: bundle 区间，闭区间。
        config:  BlockBundleCallConfigTemplate（无 number），逐 bundle for_bundle(n)。
        handler: BlockBundleWriteResultHandlerTemplate（无 number），逐 bundle for_bundle(n)。
        concurrency: 【DEPRECATED，将来去掉】in-flight task 上限。默认 None = 自适应：直接开到
                  MAX_CONCURRENCY（=200 天花板），靠 reserve 抢 slot 反压——抢不到（slot 占满/
                  RESOURCE_EXHAUSTED）就**无限退避**、不失败——真实并发自动落到"当前可用 slot 数"。
                  不需要、也不该由用户设。显式传值仍生效（封顶 MAX_CONCURRENCY），仅为兼容旧调用。
                  天花板暂不能真去掉：撞到本地线程/PID 上限时自动降到起得来的线程数（不报错、不卡死）；真去掉
                  需 SDK 改 grpc.asyncio 单线程异步（去线程模型），非 proxy 改动。
        retry:   单 bundle 失败重试次数（默认 2，即最多尝试 3 次）。
        timeout: 单 task 在 worker 上的执行上限（秒）→ TaskInput.task_timeout_ms，由 worker
                  enforce（到点 kill、返回 TIMED_OUT）；None 用 worker 默认。注意：这不是客户端等待时长。
                  上限受 worker maxTaskTimeoutMs 限制（当前部署 8h），超限被 worker 拒（InvalidArgument）。
        resolver: resolver(table_name, number) -> bundleBucket(完整文件路径)；
                  None 时用 blockx._internal.io.resolve_bundle_file（连 Glue iceberg 解析）。
        use_spark: 是否启用 spark 预过滤（默认 False）。为 True **且** config 带 operator
                  时，先用 spark 预过滤（Phase 2）；否则一律走 Phase 1（iceberg 解析 +
                  operator 透传给后端 duckdb-go），与 bundle 数无关。
        prefetch_resolve: 是否整段一次性预解析 bundle→文件 映射（默认 True）。仅在未显式传
                  resolver 时生效。开时 N 个 bundle 的 iceberg 解析从 N 次 proxy 调用降到 1 次
                  （对大 trigger 表这是并发拉不上去的主因）；未命中项回退逐 bundle 权威解析。
                  传 False 复原逐 bundle 解析（做对照 / 排查用）。
        spark_runner: Phase 2 spark 提交器，签名 (config, start, end, *, timeout) ->
                  (config_for_submit, resolver)：config_for_submit 是 operator 已剥离的模板，
                  resolver 把被过滤的表映射到 spark 输出文件 / "NO_BUNDLE_FILE"。None 时懒导入
                  blockx.spark_submit.run_spark_filter。
        progress: 进度回调。大区间（成百上千 bundle）回填耗时长，默认会打印进度避免“干等”：
                  - None（默认）：打印进度到 stdout —— 每完成约 1% 打一行，带 elapsed / 速率 /
                    ETA / 预计完成时刻（_DefaultProgress）；spark 阶段状态另由 spark_submit 打。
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
    if concurrency is None:
        concurrency = MAX_CONCURRENCY  # 自适应默认：开满天花板，靠 reserve 反压
    if concurrency < 1:
        raise ValueError(f"concurrency 必须 >= 1，收到 {concurrency}")
    if concurrency > MAX_CONCURRENCY:
        raise ValueError(
            f"concurrency={concurrency} 超过 proxy 单连接并发上限 {MAX_CONCURRENCY}；"
            f"再高会因 gRPC stream 排队而静默卡死（不报错）。请降到 <= {MAX_CONCURRENCY}"
            f"，或先调大 proxy 的 MaxConcurrentStreams 后再用 BLOCKX_MAX_CONCURRENCY 放开。"
        )

    on_progress = _DefaultProgress() if progress is None else progress
    bundle_count = end_bundle_id - start_bundle_id + 1
    # Phase 2 决策：显式 use_spark=True + 有 operator → spark 预过滤，结果换进 config/resolver。
    # 默认（use_spark=False）一律不走 spark。spark job 失败 → runner 抛 RuntimeError，整批
    # abort（不进 per-bundle 重试）。
    cleanup = None
    if _config_has_operator(config) and use_spark:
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

    # 预解析：默认（非 spark、未显式传 resolver）路径下，一次性把整段 [start,end] 的
    # bundle→文件 映射拿回来，替代逐 bundle 各来一次重解析。proxy 侧 Glue.ResolveDataFiles
    # 对大 trigger 表每次都 LoadTable+PlanFiles（~1.5s 且并发扩展性差 —— 这是 concurrency
    # 拉不上去的真正瓶颈）；整段一次调用同样 ~1.5s，于是 N 个 bundle 的解析从 N×1.5s 降到
    # 1×1.5s。未命中的 bundle（空 / 非 bundle= 布局）回退逐 bundle 权威解析，正确性不变。
    if resolver is None and prefetch_resolve:
        resolver = _build_prefetch_resolver(config, start_bundle_id, end_bundle_id)

    bundle_ids = list(range(start_bundle_id, end_bundle_id + 1))
    summary = BackfillSummary(total=len(bundle_ids))

    t0 = time.monotonic()
    try:
        # 并发跑：线程起不够（小容器 pids.max）会自动降级，不报错、不卡死（见 _map_concurrent）
        runs = _map_concurrent(
            bundle_ids,
            lambda n: _run_one(n, config, handler, resolver, retry, timeout),
            concurrency, label="backfill",
        )
        with closing(runs):
            done = 0
            for bundle_id, ok, code, message, written in runs:
                if ok:
                    summary.succeeded += 1
                    summary.written_rows += written
                else:
                    summary.failed += 1
                    summary.failed_bundles.append(bundle_id)
                    summary.failure_codes[code] += 1
                    summary.failure_details.append(
                        BackfillFailure(bundle_id, code, message)
                    )
                    # 失败当场打出来，别让用户等整批跑完才知道哪挂了。主线程内单点
                    # 打印，不会和 worker 线程交错；只在重试耗尽的最终失败才到这，不误报
                    # 重试后自愈的瞬时错。末尾 summary 仍给全量汇总（分布 + 列表）。
                    print(
                        f"[backfill] ✗ bundle {bundle_id} 失败: {code}"
                        + (f" — {message}" if message else ""),
                        flush=True,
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
