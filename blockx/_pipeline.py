"""Pipeline — 上层封装（见 docs/pipeline-plan.md）。

对用户只暴露两个动词，隐藏 bundle / 集群 / slot / watch：
  - backfill(block_start, block_end=None): 历史批量回填（bundle 快 + 首尾 block 精确）。
  - update(...):                           实时 + 自带 block 回填（catch-up 补齐 → 追平转订阅）。

blockdb-py 懒导入：Pipeline 运行期要读 `_height` / 起订阅 / 查 meta，依赖 blockdb-py，
但不在 `import blockx` 时硬依赖。
"""

import queue
import threading
import time
import traceback
from dataclasses import dataclass
from typing import Optional

from blockx._backfill import backfill_block_bundles, run_bundle_ids, _fmt_duration
from blockx._block_backfill import DEFAULT_BLOCK_CONCURRENCY, run_blocks, run_one_block
from blockx._bundle import BUNDLE_SIZE, bundle_height_range
from blockx._call_config import BlockBundleCallConfigTemplate
from blockx._handler import (
    BlockTableWriteHandler,
    NormalTableWriteHandler,
)

# —— update 编排常量（见 docs/pipeline-plan.md §1/§3；proxy 实测后可调）——
BATCH = 300                       # catch-up 每小批高度数（= scan 批 = 提交粒度）
RESCAN_S = 60                     # 补块时隔多久重扫一次 target `_height`（看别人补到哪了）
REALTIME_SEAM_LOOKBACK_S = 5 * 60    # 追平转订阅：小窗重叠起点（幂等兜底）
L1_LOOKBACK_S = 20 * 60              # L1 target 无高度进度 → 默认回看
PROGRESS_INTERVAL_S = 5              # update 进度打印间隔（秒）：太密刷屏、太疏看不到动静
IDLE_CHECK_S = 3 * 60                # 实时段：这么久没块可处理就自查一次（在等谁 / 是不是漏块了）
REALTIME_RESTART_WAIT_S = 10         # 实时段异常结束后，隔多久重新订阅（防原地打转）
PUMP_JOIN_S = 10                     # 退出实时段时等收块线程收摊的上限
_STREAM_END = object()               # 队列里的哨兵：收块线程结束了
MAX_FAIL_LINES = 20                  # 汇总里最多逐条列几段失败（再多只给个数，免得刷屏）
# backfill 的重试策略：**不在中途重试**，整段跑完后把失败的统一扫 RETRY_ROUNDS 轮。
# 当场重试多半撞的是同一堵墙（slot 被占满 / 后端在扩容 / 上游抖动），隔一段时间再来成功率
# 高得多；也不会拖慢主流程。总尝试次数和原来的"当场重试 2 次"一样是 3 次，只是挪了时机。
RETRY_ROUNDS = 2                     # 收尾自动重试的轮数
RETRY_WAIT_S = 30                    # 每轮重试前先歇多久（给瞬时故障恢复的时间）
# 只读 RPC（读 `_height` / 查 meta / scan 三元组）的退避重试，见 `_retry_read`。
READ_RETRY = 3                       # 首次之外最多再试几次
READ_RETRY_BASE_S = 1                # 退避基数，逐次翻倍：1s → 2s → 4s（最坏多等 7s）


def _table_name(t) -> str:
    return getattr(t, "name", t) if t is not None else ""


def _retry_read(what, call):
    """跑一个**只读**的后端调用，撞上抖动就退避重试，试完还不行才抛。

    catch-up 是个长跑循环：每轮读一次 target 的 `_height`、每个上游各读一次共识高度、每小批
    scan 一次区块三元组。这些调用只读、幂等，重试没有副作用；而后端抖一下原本会把异常一路抛穿
    `update()`、进程 exit 1，perpetual 调度再把整条 pipeline 从头拉起来重走一遍 catch-up
    ——代价比就地等几秒大得多。
    （2026-08-19 查 prod 上 `contract.raw_contract.eth` 最近 30 次运行：6 次死在这类抖动上，
     5 次是 `UNAVAILABLE: dial tcp 172.24.x:8080 i/o timeout`、1 次是 read service 序列化
     响应失败的 `INTERNAL: grpc: error while marshaling: string field contains invalid UTF-8`
     ——都是隔一会儿再读就好的。）

    只重试**说不准是不是暂时的**那几个码。`NOT_FOUND` / `INVALID_ARGUMENT` /
    `PERMISSION_DENIED` 这类再试一百次也一样的直接抛——尤其 `NOT_FOUND`：`_block_table_meta`
    拿它区分 L1/L2，在这儿多等几秒纯属白等。`INTERNAL` 归到可重试这边：后端把一切内部错误都
    塞在这个码里（含表不存在那种 MySQL 原文），真是死错时无非多等 7 秒报同样的错，换来的是能
    扛过真正的抖动。
    """
    import grpc  # 懒导入：只为判错误码，和 blockdb-py 一样不进 `import blockx` 的硬依赖

    retryable = {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.UNKNOWN,
    }
    delay = READ_RETRY_BASE_S
    for left in range(READ_RETRY, -1, -1):
        try:
            return call()
        except grpc.RpcError as e:  # noqa: PERF203
            if left == 0 or e.code() not in retryable:
                raise
            detail = str(e.details() or "").replace("\n", " ")[:200]
            print(f"[pipeline] {what} 失败（{e.code().name}: {detail}）"
                  f"——{delay}s 后重试，还剩 {left} 次", flush=True)
            time.sleep(delay)
            delay *= 2


def _bundle_of(height: int) -> int:
    """区块高度 → 包含它的 bundle id。

    bundle 语义（见 _bundle.py）：bundle 0 = 高度 0；bundle N = (N-1)*1000+1 .. N*1000。
    """
    if height < 0:
        raise ValueError(f"block height 不能为负: {height}")
    if height == 0:
        return 0
    return (height - 1) // BUNDLE_SIZE + 1


def _source_latest_height(source_names) -> int:
    """多个 source 的【严格共识】取 min = 所有 source 都【连续】处理到的最高高度。

    每个 source 的共识 = 其 `_height` 第一段连续区间右端（见 `_consensus_height`，遇 gap 即停）；
    跨 source 取 min，保证该高度上每个 source 都有数据、不越过任一 source 的 gap。backfill 的
    end 默认、update 的 latest 都用它。无 source → 0。
    """
    if not source_names:
        return 0
    return min(_consensus_height(name) for name in source_names)


def _upstream_heights(names) -> dict:
    """逐个上游表的共识高度 `{表名: 高度}`（一表一次 RPC，调用方拿去取 min / 报是谁拖后腿）。"""
    return {name: _consensus_height(name) for name in names}


def _block_table_meta(table_name):
    """查一张表是不是 L2 block 表，是则返回其 block_table 元信息，否则 None。

    返回 `{id, type, chain_id, start_height}`（L2 block 表，type ∈ state/event…，chain_id
    是所在链，start_height 见 `_start_height`）；普通 L1 表返回 None。走 blockdb-py 的
    `BlockMetaService.GetBlockTable`——这是内部进阶接口（SDK 未开公共入口），先从
    `_grpc_client` 取；blockdb-py 将来暴露公共 meta accessor 再切换。

    L1 判定：GetBlockTable 对非 block 表返回 NOT_FOUND → None（proxy 实测确认：L1 表
    `address.address_received_nft.eth` 返回 `NOT_FOUND: block table ... not found`；
    L2 `chain.block.op` 返回 `{id, type:'event', chain_id:'op', start_height:0}`）。空 id
    也兜底当 L1。
    """
    import grpc  # blockdb-py 的错误码判定
    from blockdb._grpc_client.blockdb import get_block_table  # 内部 meta 入口

    try:
        meta = _retry_read(f"查 {table_name} 的 block table 元信息",
                           lambda: get_block_table(table_name))
    except grpc.RpcError as e:  # noqa: PERF203
        if e.code() == grpc.StatusCode.NOT_FOUND:
            return None  # 不是 block 表 → L1 普通表
        raise
    bt = (meta or {}).get("block_table") or {}
    return bt if bt.get("id") else None


_start_height_cache = {}


def _start_height(table_name) -> int:
    """一张表的【起始高度】：**比它低的高度按定义不存在**，不该回填、也补不进去。

    服务端三条写入路径都按它拦（逐块写 / bundle 写 / batch 写，低于起点一律 QueryRejected；
    bundle 是"整段都在起点之下"才拒，跨着起点的 bundle 放行），共识高度也从它起算。所以
    这条 pipeline 的一切"从哪开始"都得问它，不能再默认从 0 起——多数表确实是 0，但不是全部
    （2026-08-18 实测 `alphacop.st2.eth` = 25723889；这值本身也会变，见下）。

    L1 普通表 / 查不到 → 0（没有区块高度这回事）。

    **进程内缓存**：catch-up 每轮都要为 target + 每个上游各问一次，不缓存就是每轮多打 N 次
    meta RPC。缓存是安全的：服务端只允许改【空表】的 start_height，一张正在写的表这个值不会动。
    """
    if table_name in _start_height_cache:
        return _start_height_cache[table_name]
    meta = _block_table_meta(table_name)
    if meta is None:
        h = 0                       # L1 表 / 不存在：没有高度概念
    elif "start_height" not in meta:
        # 老 blockdb-py 会把这个字段整个吃掉（vendored proto 里没有 field 4 + 手抄 dict 只
        # 抄三个 key），拿不到就只能默认 0——而这正是"起点不为 0 的表被从 0 补"的错法：
        # 每块都被服务端拒，或者更糟，用户以为补上了。宁可开跑前就报清楚。
        raise RuntimeError(
            f"当前 blockdb-py 读不到 block table 的 start_height（{table_name}）。"
            "回填起点要靠它，缺了只能默认从 0 起，起点不为 0 的表会被服务端逐块拒掉。"
            "请升级 blockdb-py 后重跑。")
    else:
        h = int(meta.get("start_height") or 0)
    _start_height_cache[table_name] = h
    return h


def _fetch_block_triples(chain, start, end):
    """scan `chain.block.<chain>` 取 [start, end]（闭区间）的区块三元组，升序。

    catch-up 逐块提交要 `{id, height, timestamp}` 三元组；这里一条 scan 拿一小批（调用方按
    BATCH 分段，别一次拉太大）。scan 约束（proxy 实测 + blockdb-py Table.scan）：**不能带
    ORDER BY / LIMIT / 分号**（否则 `disallowed clause`），带点表名要反引号，用 WHERE 控范围
    （block_height 有索引，range 查不限行数）。排序在客户端做。

    实测（chain.block.op）：列名确为 block_id/block_height/block_timestamp，可直接 scan。
    """
    from blockdb import Table  # 懒导入：运行期依赖 blockdb-py

    table = f"chain.block.{chain}"
    sql = (
        f"SELECT block_id, block_height, block_timestamp FROM `{table}` "
        f"WHERE block_height >= {int(start)} AND block_height <= {int(end)}"
    )
    rows = _retry_read(f"scan {table} 的 [{int(start):,}, {int(end):,}]",
                       lambda: Table(table).scan(sql))
    triples = [
        {
            "id": r.get("block_id"),
            "height": int(r.get("block_height")),
            "timestamp": r.get("block_timestamp"),
        }
        for r in rows
    ]
    triples.sort(key=lambda t: t["height"])  # scan 禁 ORDER BY → 客户端排
    return triples


def _consensus_height(table_name) -> int:
    """target 已处理的【共识高度】= `<table>._height` 第一段连续区间的右端（遇 gap 即停）。

    读 `_height` `order by block_height_start asc, limit 1` → `block_height_end`；无行 →
    `start_height - 1`（一块都没处理，下一块该做的是起点那块）。与 blockdb-py Aligned 的
    共识算法一致：从共识+1 续，任何 gap 一定被填，不漏块（见 docs/pipeline-plan.md §2）。

    为什么空表不能返回 0：起点不为 0 的表（见 `_start_height`），0 会被当成"已经处理到 0 了"
    参与 min / 区间校验，算出来的回填区间和"上游到哪了"全是错的。
    """
    from blockdb import Table  # 懒导入：运行期依赖 blockdb-py

    rows = _retry_read(
        f"读 {table_name}._height（共识高度）",
        lambda: Table(f"{table_name}._height").filter_rows(
            filters="", order_by="block_height_start asc", limit=1))
    if rows:
        return int(rows[0].get("block_height_end", 0))
    return _start_height(table_name) - 1


def _covered_intervals(table_name):
    """`<table>._height` 的**全部**已处理区间，按起点升序 `[(start, end), ...]`。

    每行是一段已提交的高度闭区间，写入侧已把相邻/重叠的合并成极大区间。这里一次全量拉
    （`limit=0`）：实测 `token.token_transfer.eth._height` 碎到 9249 段时也只要 0.1s，
    不值得分页。

    与 `_consensus_height`（只取第一段的右端）的区别：那个一遇到 gap 就停，看不见 gap
    之后的部分；补块要跳过"别人已经补好的中段"，就必须拿到完整区间表。
    """
    from blockdb import Table  # 懒导入：运行期依赖 blockdb-py

    rows = _retry_read(
        f"读 {table_name}._height（全部已处理区间）",
        lambda: Table(f"{table_name}._height").filter_rows(
            filters="", order_by="block_height_start asc", limit=0))
    return sorted((int(r.get("block_height_start", 0)), int(r.get("block_height_end", 0)))
                  for r in rows)


def _missing_ranges(covered, lo, hi):
    """`[lo, hi]`（闭区间）里 **没被 covered 覆盖** 的高度段，升序 `[(lo, hi), ...]`。

    covered 来自 `_covered_intervals`（允许乱序/重叠/相邻，这里自己归一）。这就是补块的
    待办清单：
      - `_height` 空 → 整段 `[lo, hi]` 都要补；
      - 最小一段不从 lo 起（底部有洞，eth token_transfer 实测 [12518, ...]）→ 第一个洞
        就是 `[lo, 12517]`，不会像旧的"第一段右端"那样把底部的洞当成已处理；
      - 中段已被别人（backfill / 另一条 update）补好 → 不出现在洞里，整段跳过。
    """
    holes = []
    cur = lo
    for start, end in sorted(covered):
        if end < cur:            # 整段在已补位置之前 → 无关
            continue
        if start > hi:           # 已经越过右界 → 后面的更不用看
            break
        if start > cur:
            holes.append((cur, min(start - 1, hi)))
        cur = max(cur, end + 1)
        if cur > hi:
            return holes
    if cur <= hi:
        holes.append((cur, hi))
    return holes


def _assert_table_exists(table_name, role):
    """表不存在就直接报错（开跑前检查用）。

    为什么不能只靠 `_block_table_meta`：它对**普通 L1 表**和**根本不存在的表**都返回 None
    （`GetBlockTable` 两种情况都是 NOT_FOUND），只用它会把打错的表名默默当成 L1 表照跑，
    然后每块/每 bundle 都 PLUGIN_FAILED。所以再查一次通用 `GetTable` 才能区分两者。
    """
    import grpc
    from blockdb._grpc_client.blockdb import get_table

    try:
        resp = _retry_read(f"查 {table_name} 存不存在", lambda: get_table(table_name))
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.NOT_FOUND:
            raise ValueError(
                f"{role}表不存在：{table_name}（表名打错了？或者还没建）"
            ) from None
        raise
    if not ((resp or {}).get("table") or {}).get("id"):
        raise ValueError(f"{role}表不存在：{table_name}（表名打错了？或者还没建）")


def _now_epoch_minus(seconds) -> int:
    """现在往前 `seconds` 秒的 Unix epoch（秒，int）。

    Subscribe 的 start_at = 服务端 `created_at` 游标，wire 上是 **int64 秒级 epoch**
    （不是 RFC3339 串——只有 `block.timestamp` 才是串）。传字符串会 TypeError，且被
    `Subscribe.listen()` 的 `except: continue` 静默吞成"卡住"。小窗重叠起点用。
    """
    return int(time.time()) - int(seconds)


def _split_bundle_range(start, end):
    """把 [start, end]（闭区间高度）拆成【整 bundle 区间 + 首尾不满一 bundle 的 block 区间】。

    整 bundle = 高度区间完全落在 [start, end] 内的 bundle（用快的 bundle task 跑）；
    首/尾不足一个 bundle 的零头用慢的 block task 跑（见 docs/pipeline-plan.md、backfill 拆分）。

    返回 (full_bundles, block_ranges)：
      - full_bundles: (first_bundle, last_bundle) 闭区间；无整 bundle 时为 None。
      - block_ranges: [(lo, hi), ...] 高度闭区间列表（可能空 / 一段 / 两段）。
    """
    b_start = _bundle_of(start)
    b_end = _bundle_of(end)
    lo_of = lambda n: bundle_height_range(n)[0]
    hi_of = lambda n: bundle_height_range(n)[1]
    # 含 start 的 bundle 若不是从 start 起，则它是首零头，整 bundle 从下一个起
    first_full = b_start if lo_of(b_start) >= start else b_start + 1
    # 含 end 的 bundle 若不到 end 收尾，则它是尾零头，整 bundle 到上一个止
    last_full = b_end if hi_of(b_end) <= end else b_end - 1

    if first_full > last_full:
        return None, [(start, end)]  # 跨不满一个整 bundle → 整段走 block

    block_ranges = []
    full_lo, full_hi = lo_of(first_full), hi_of(last_full)
    if start < full_lo:
        block_ranges.append((start, full_lo - 1))   # 首零头
    if end > full_hi:
        block_ranges.append((full_hi + 1, end))      # 尾零头
    return (first_full, last_full), block_ranges


class _Ticker:
    """按时间节流的打印闸门：每 interval 秒最多放行一次（首次调用立即放行）。

    catch-up 一小批（BATCH=300 块）可能几秒就跑完，逐批打会刷屏；实时逐块打更甚。
    统一用它把 update 的进度压到「大约每几秒一行」。
    """

    def __init__(self, interval=PROGRESS_INTERVAL_S):
        self.interval = interval
        self._last = 0.0

    def due(self) -> bool:
        now = time.monotonic()
        if now - self._last >= self.interval:
            self._last = now
            return True
        return False


def _print_submit_caveat(target):
    """开工前先讲清楚：后面进度里的数字都是**提交**进度，不是落库进度。

    和 backfill 汇总（`BackfillResult.__str__`）说的是同一件事：task 成功只代表 worker 受理
    了这段活儿，写库是后台异步做的。update 长跑，用户多半只盯着进度行看，所以这句必须在
    header 里说一次，否则"已提交到高度 X"很容易被当成"数据已经到 X 了"。
    """
    print("[update] ⚠ 下面进度里的「已提交」= 任务派下去了、worker 受理了，"
          "不等于数据已经落表：", flush=True)
    print("[update]   写库是后台异步做的，提交完还要一段时间才陆续可查。", flush=True)
    print(f"[update]   看真实进度：到前端 table 页面看 {target} 的 _write 表。", flush=True)


def _print_update_header(target, source_names, holes, latest, depends=None, origin=0):
    """update 开工前先把【当前高度分布】摊开讲清楚（尤其"要从头开始补"这个坑）。

    holes = `_missing_ranges` 算出的待补段。target 表空 / `_height` 底部有洞时第一个洞就是
    从 `origin`（起始高度，见 `_start_height`）起的，意味着 catch-up 会从头一块一块补——
    数据量大时非常慢，用户必须先知道这件事，才能决定是不是先用 pipe.backfill(...) 走 bundle
    快速回填。
    """
    todo = sum(hi - lo + 1 for lo, hi in holes)
    print("=" * 56, flush=True)
    print(f"[update] target = {target}", flush=True)
    print(f"[update] source = {', '.join(source_names)}", flush=True)
    if depends:
        print(f"[update] depends = {', '.join(depends)}（严格依赖：它没就绪的高度不处理）",
              flush=True)
    print(f"[update] source 最新共识高度 = {latest:,}", flush=True)
    if origin:
        print(f"[update] 起始高度 = {origin:,}（更低的高度按定义不存在，不补）", flush=True)
    if not holes:
        print("[update] target 在该高度内没有空洞 → 跳过【补块】，直接进【实时】", flush=True)
        _print_submit_caveat(target)
        print("=" * 56, flush=True)
        return
    head = "、".join(f"[{lo:,}, {hi:,}]" for lo, hi in holes[:3])
    more = f" …… 等 {len(holes):,} 段" if len(holes) > 3 else ""
    print(f"[update] target 待补空洞：{head}{more}，共 {todo:,} 块", flush=True)
    print(f"[update] 补块起点 = {holes[0][0]:,}"
          f"（= target `_height` 里从起始高度 {origin:,} 起第一个没覆盖的高度；"
          f"已覆盖的段整段跳过）", flush=True)
    pace = ("一块一块顺序补" if DEFAULT_BLOCK_CONCURRENCY <= 1
            else f"一块一块补，最多同时补 {DEFAULT_BLOCK_CONCURRENCY} 块")
    print(f"[update] 先进【补块】阶段（{pace}，慢），每 {RESCAN_S} 秒重扫一次 `_height`"
          f"（别人 backfill 补掉的会自动跳过），补完转【实时】", flush=True)
    if todo > BUNDLE_SIZE:
        print(f"[update] ⚠ 待补 {todo:,} 块，这样一块一块补会非常久。"
              f"建议另开一个 pipe.backfill 成批补（快得多，两边可以同时跑）：", flush=True)
        print(f"[update]     pipe.backfill(block_start={holes[0][0]}, block_end={latest})",
              flush=True)
    _print_submit_caveat(target)
    print("=" * 56, flush=True)


def _print_catch_up_progress(cursor, done, total, t0):
    """catch-up 进度：现在提交到哪、这轮还剩多少、速率 + ETA（由 _Ticker 节流调用）。

    `cursor` 是**本地游标**（提交到哪了），不是 `_height` 里登记的高度——所以措辞是
    "已提交到"不是"已补到"，落库进度见 `_print_submit_caveat` 指的 `_write` 表。
    """
    elapsed = time.monotonic() - t0
    line = (f"[update][补块] 已提交到高度 {cursor:,}"
            f"（本次提交 {done:,} 块，本轮待补 {total:,}）")
    if done > 0 and elapsed > 0 and total > 0:
        rate = done / elapsed
        line += (f" | {min(done / total, 1) * 100:.1f}%"
                 f" | elapsed {_fmt_duration(elapsed)}"
                 f" | ETA {_fmt_duration(max(0, total - done) / rate)}"
                 f" | ~{rate:.1f} block/s")
    print(line, flush=True)


def _print_tail_progress(done, total, start):
    """首尾 block 段进度（每小批打一行，带 elapsed / ETA / 速率），复用 bundle 那套时长格式。"""
    elapsed = time.monotonic() - start
    line = f"[backfill] 尾巴 block {done}/{total}"
    if done > 0 and elapsed > 0 and total > 0:
        rate = done / elapsed
        eta = (total - done) / rate
        line += (f" | {done / total * 100:.1f}%"
                 f" | elapsed {_fmt_duration(elapsed)}"
                 f" | ETA {_fmt_duration(eta)}"
                 f" | ~{rate:.1f} block/s")
    print(line, flush=True)


@dataclass
class BackfillResult:
    """pipe.backfill 结果：整 bundle 段的 BackfillSummary + 首尾 block 段的统计。"""

    bundle_summary: object = None          # backfill_block_bundles 的 BackfillSummary（无整 bundle 时 None）
    tail_done: int = 0                     # 首尾 block 段成功块数
    tail_failures: Optional[list] = None   # [(height, code, msg), ...]
    tail_written_rows: int = 0             # 首尾 block 段落库行数
    block_start: Optional[int] = None      # 本次回填的高度区间（打汇总用）
    block_end: Optional[int] = None
    target_table: Optional[str] = None     # 写到哪张表（汇总里指路"去哪看真实进度"用）
    retry_rounds: int = 0                  # 收尾自动重试跑了几轮（0 = 没失败过，没重试）
    retry_recovered_blocks: int = 0        # 重试救回来多少块
    wall_seconds: float = 0.0              # 整段耗时（含成批段、逐块段和收尾重试）

    @property
    def ok(self) -> bool:
        bundle_ok = self.bundle_summary is None or self.bundle_summary.ok
        return bundle_ok and not (self.tail_failures or [])

    @property
    def written_rows(self) -> int:
        """整段落库总行数 = bundle 段 + 首尾 block 段。"""
        bundle_written = getattr(self.bundle_summary, "written_rows", 0) if self.bundle_summary else 0
        return int(bundle_written) + int(self.tail_written_rows)

    @property
    def done_blocks(self) -> int:
        """成功的【块】数：成批段一个 bundle 折算 BUNDLE_SIZE 块，加上逐块段。"""
        ok_bundles = getattr(self.bundle_summary, "succeeded", 0) if self.bundle_summary else 0
        return int(ok_bundles) * BUNDLE_SIZE + int(self.tail_done)

    @property
    def failed_ranges(self) -> list:
        """失败的【高度区间】列表，按高度升序：[(lo, hi, code, message), ...]。

        两段的失败统一换算成高度，用户拿到就能直接重跑（API 本来就是按高度的，报 bundle
        号没法用）：成批段一个 bundle → 它的 1000 块高度区间；逐块段把连续高度合并成段。
        """
        out = []
        details = getattr(self.bundle_summary, "failure_details", None) or []
        for d in details:
            lo, hi = bundle_height_range(d.bundle_id)
            out.append((lo, hi, d.code, d.message))
        # 逐块失败：按高度排序后合并连续段（同 code 才合，免得把不同原因糊在一起）
        for height, code, msg in sorted(self.tail_failures or []):
            if out and out[-1][1] == height - 1 and out[-1][2] == code:
                lo, _hi, c, m = out[-1]
                out[-1] = (lo, height, c, m)
            else:
                out.append((height, height, code, msg))
        out.sort(key=lambda r: r[0])
        return out

    def __str__(self) -> str:
        """整段统一汇总（backfill 结束自动打印，用户不用再 print）。

        成批段和逐块段合在一张表里说，失败一律换算成【高度区间】并附重跑命令——报 bundle
        号用户没法直接用（backfill 的入参是高度）。

        措辞上一律说"已提交"不说"成功"：task 返回成功只代表 worker 受理了这段活儿、写库
        任务已经派下去，落库是后台异步做的，这一刻数据不一定都进表了。所以最后固定附一句
        去哪看真实进度（前端 table 页面的 `_write` 表），免得用户拿这份汇总当"数据已经齐了"
        的凭证。不指路 `._height` / `._bundle`——那是内部登记表，不作为推荐用法。
        """
        span = (f"[{self.block_start:,}, {self.block_end:,}] 共 "
                f"{self.block_end - self.block_start + 1:,} 块"
                if self.block_start is not None and self.block_end is not None else "")
        failed = self.failed_ranges
        n_failed_blocks = sum(hi - lo + 1 for lo, hi, _c, _m in failed)

        lines = ["=" * 56]
        lines.append(f"[backfill] 汇总 {'✓ 全部提交成功' if self.ok else '✗ 有提交失败'}"
                     + (f" | 区间 {span}" if span else ""))
        lines.append(f"  耗时 {_fmt_duration(self.wall_seconds)} | "
                     f"worker 报告写入 {self.written_rows:,} 行")
        lines.append(f"  已提交 {self.done_blocks:,} 块  |  提交失败 {n_failed_blocks:,} 块")
        if self.retry_rounds:
            lines.append(f"  期间自动重试了 {self.retry_rounds} 轮，"
                         f"救回 {self.retry_recovered_blocks:,} 块"
                         + ("（下面这些是重试完仍没成的）" if failed else ""))

        if failed:
            codes = {}
            for _lo, _hi, code, _m in failed:
                codes[code] = codes.get(code, 0) + 1
            lines.append("  失败原因: " + "，".join(f"{c} × {n}" for c, n in codes.items()))
            lines.append("  失败的高度区间：")
            for lo, hi, code, msg in failed[:MAX_FAIL_LINES]:
                span_txt = f"[{lo:,}, {hi:,}]" if hi > lo else f"[{lo:,}]"
                lines.append(f"    {span_txt}  {code}" + (f" — {msg}" if msg else ""))
            if len(failed) > MAX_FAIL_LINES:
                lines.append(f"    …还有 {len(failed) - MAX_FAIL_LINES} 段"
                             f"（完整列表见 result.failed_ranges）")
            lines.append("  重跑失败的部分：")
            for lo, hi, _c, _m in failed[:MAX_FAIL_LINES]:
                lines.append(f"    pipe.backfill(block_start={lo}, block_end={hi})")
            if len(failed) > MAX_FAIL_LINES:
                lines.append(f"    …（其余见 result.failed_ranges）")
        lines.append("  ⚠ 这里的「已提交」= 任务派下去了、worker 受理了，不等于数据已经落表：")
        lines.append("    写库是后台异步做的，提交完还要一段时间才陆续可查。")
        tbl = self.target_table or "目标表"
        lines.append(f"    看真实进度：到前端 table 页面看 {tbl} 的 _write 表。")
        lines.append("=" * 56)
        return "\n".join(lines)


@dataclass
class Trigger:
    """一个触发源：这张表来了新块，就拿它的行跑这个函数（+ 可选预过滤 operator）。

    func 接受 callable / Function / functionId 字符串；或用 code 传源码串
    （二选一，透传给底层 _resolve_func）。

    params 是函数的位置参数，源表行的位置写 `SOURCE_ROW`：

        Trigger(table="chain.trace.op", func="token.trace_to_token_transfer",
                params=["op", SOURCE_ROW])      # 函数签名 fn(chain_id, record)

    行放第几个由函数自己定，SOURCE_ROW 放对应位置即可。老写法
    `f"${{{表名}}}"` 仍然有效（SOURCE_ROW 就是它的免手拼版本）。
    """

    table: object
    func: object = None
    params: Optional[list] = None
    operator: object = None
    code: object = None

    def _to_source(self) -> dict:
        d = {"table": self.table, "params": list(self.params or [])}
        if self.func is not None:
            d["func"] = self.func
        if self.code is not None:
            d["code"] = self.code
        if self.operator is not None:
            d["operator"] = self.operator
        return d


class Pipeline:
    """一条「源表 → 函数 → 目标表」的派生流水线。见 docs/pipeline-plan.md。

    Args:
        triggers:     list[Trigger]（或等价 dict）。至少一个。
        target_table: 目标表名（或有 .name 的表对象）。
        depends:      严格依赖的上游表：不触发函数、也不当入参，但函数会在 worker 里点查它，
                      所以它没就绪的高度一律不处理。实时段由 Aligned 的 strict_align 把关；
                      backfill / 补块段和 trigger 源一起纳入高度门槛（见 `_upstream_names`）。
        condition:    可选，仅写 L1 普通表时有意义，透传给 NormalTableWriteHandler。

    **同一张表可以既在 triggers 又在 depends 里**（下称「两栖」），比如既要拿它的新行触发
    函数、又要在函数里点查它自己已经处理好的历史行：

        Pipeline(
            triggers=[Trigger(table="contract.contract_raw.eth", func=...),
                      Trigger(table="chain.event.eth", func=...)],
            depends=["contract.contract_raw.eth"],   # 同一张表再写一遍，这是对的
            target_table="...")

    两个位置的职责不同，写一边不能替代另一边：写进 triggers，它的新块才会产生候选高度、
    才会参与「每张 trigger 表在这个高度是否都到齐」的判定、yield 出去的 block 也取自它；
    写进 depends，才会去查它 `_height` 的共识高度、要求该高度确实已经处理完。

    ⚠ 两栖写法要求 **blockdb-py >= v0.1.23**。更早的版本 `Aligned._process` 是
    `if loose / elif strict`，两栖表的事件只走 loose 那支，它的共识水位永远停在 0，
    实时段一条都放不出来（表现为静默卡住）。
    """

    def __init__(self, triggers=None, target_table=None, depends=None, condition=None):
        if not triggers:
            raise ValueError("Pipeline 至少要一个 trigger")
        if not target_table:
            raise ValueError("Pipeline 需要 target_table")
        self.triggers = list(triggers)
        self.target_table = _table_name(target_table)
        self.depends = [_table_name(d) for d in (depends or [])]
        self.condition = condition
        self._chain_id = None      # _chain() 的缓存：一条 pipeline 的链不会中途换
        self._warned_low_target_start = False   # target 起点配低了的提醒，只打一次

    # ---- 内部 ----
    def _trigger_sources(self) -> list:
        return [
            t._to_source() if isinstance(t, Trigger) else dict(t)
            for t in self.triggers
        ]

    def _source_names(self) -> list:
        return [_table_name(s.get("table")) for s in self._trigger_sources()]

    def _upstream_names(self) -> list:
        """所有**必须就绪**的上游表 = trigger 源 + depends（去重、保序）。

        depends 不触发函数、也不当入参，但函数会在 worker 里点查它——它没就绪就跑，等于拿
        空/旧数据算出结果、还把该高度标记成已处理，和跨过 source 的洞回填是同一类错误。
        所以凡是"上游到哪了"的判断（backfill 的缺省 end 与区间校验、update 的补块目标、
        实时段的落后判定）都按这个集合取 min，不能只看 trigger 源。
        实时段另有 Aligned strict_align 把关；补块/回填没有那道关，全靠这里。

        去重：两栖表（既 trigger 又 depends，见类 docstring）在两个列表里各出现一次，不去
        重就要为同一张表多查一次 `_height`——门槛是取 min，查两遍结果也一样，纯浪费 RPC。
        """
        names = []
        for n in self._source_names() + self.depends:
            if n not in names:
                names.append(n)
        return names

    def _ready_height(self) -> int:
        """所有上游（含 depends）都连续就绪到的最高高度。"""
        return _source_latest_height(self._upstream_names())

    def _make_bundle_write_handler(self, is_l2):
        """bundle 段写入 handler（is_l2 由调用方查一次传入，避免重复查 meta）：
        L2 → `BlockTableWriteHandler` 模板态（不带 block_bundle，backfill 逐 bundle 调
        for_bundle(n) 实例化；condition 对 L2 无意义，忽略）；
        L1 → `NormalTableWriteHandler`（透传 condition）。"""
        if is_l2:
            return BlockTableWriteHandler(targetTable=self.target_table)
        return NormalTableWriteHandler(
            targetTable=self.target_table, condition=self.condition)

    # ---- 动词 ----
    def backfill(self, block_start, block_end=None, *, progress=None):
        """历史批量回填 [block_start, block_end]（闭区间，区块高度）。

        - block_end 不填 → 读 source 严格共识（多 source 取 min，见 _source_latest_height）。
        - **精确到高度**：整段 bundle 用 bundle task 跑（快）；首/尾不满一个 bundle 的零头
          用 block task 跑（慢但精确，不会多算 [start,end] 之外的高度）。见 _split_bundle_range。
        - **并发/重试/timeout 不暴露给用户**：现用内部默认。timeout 一律 None = worker 默认
          （即服务端最大，当前部署 8h），Pipeline 不给用户设。TODO（大改，见 docs/pipeline-plan.md）：
          并发改成"抢到 slot 就多跑、抢不到退避"的自适应（不给固定 K）。
        - **失败不在中途重试，整段跑完后统一扫 RETRY_ROUNDS(=2) 轮**：跑的时候失败的先记下
          （✗ 那行会写明"稍后统一重试"），全部跑完歇 RETRY_WAIT_S 秒再单独重跑它们，救回多少
          都会打出来。写入幂等，成功过的不会重跑。
        - **进度与汇总自动打印**：开头一行拆分计划，跑的过程中带 ETA，结束打整段汇总——
          用户不需要再 `print(result)`。
        - **跑之前先校验区间**：block_end 超出 source 的连续（共识）高度 → 直接 ValueError，
          不提交任何 task。上游没就绪的高度不能回填，否则会把下游写成空的还标记成已处理。

        返回 BackfillResult（bundle 段 BackfillSummary + 首尾 block 段统计），留给需要
        程序化判断 ok / written_rows 的调用方。
        """
        if block_start < 0:
            raise ValueError(f"block_start({block_start}) 不能为负")
        origin = self._origin_height()   # 起始高度：低于它的高度按定义不存在
        # 一表查一次共识高度：缺省 end、区间校验共用（**含 depends**，见 _upstream_names）
        heights = _upstream_heights(self._upstream_names())
        source_ready = min(heights.values()) if heights else 0
        if source_ready < origin:
            slow = "、".join(n for n, h in heights.items() if h == source_ready)
            raise ValueError(
                f"上游还没有可回填的数据：{slow} 一块都还没处理到"
                f"（起始高度是 {origin:,}）。等上游有数据了再回填。")
        if block_end is None:
            block_end = source_ready   # 自动模式：追到所有上游都就绪的那个高度
        if block_end < origin:
            raise ValueError(
                f"回填区间 [{block_start:,}, {block_end:,}] 整段都在起始高度 {origin:,} 之下。"
                f"比起始高度低的高度按定义不存在（上游没有数据、也写不进 target），没什么可补的。"
                f"是不是 block_end 填错了？")
        if block_start < origin:
            # 起点之下的高度不存在，用户写 0 是很自然的偷懒写法，夹上来就是了；但要说一声，
            # 否则汇总里"共 N 块"和他预期的对不上，会以为漏补了。
            print(f"[backfill] block_start={block_start:,} 低于起始高度 {origin:,}，"
                  f"已自动改成 {origin:,}（更低的高度按定义不存在，补不了也不用补）", flush=True)
            block_start = origin
        if block_end < block_start:
            raise ValueError(f"block_end({block_end}) < block_start({block_start})")

        # 开跑前先校验区间落在上游的【连续】数据里（共识高度，遇第一个 gap 即止）。
        # 越界的高度上游其实还没就绪：后端在那个 bundle 找不到数据文件，会当【空 bundle】空写，零头 block
        # 更是 scan 不到直接跳过——等于把下游那些高度**写成空的并标记成已处理**，将来上游数据
        # 到了也补不回来了。结果还报"成功、0 行"，用户填错（比如多打一位）毫无察觉。所以宁可
        # 跑之前就报错，一个 task 都不提交。
        if block_end > source_ready:
            slow = "、".join(n for n, h in heights.items() if h == source_ready)
            raise ValueError(
                f"回填区间超出上游已就绪的范围：{slow} 连续数据只到 {source_ready:,}，"
                f"而你要回填到 {block_end:,}（多出 {block_end - source_ready:,} 块）。"
                f"这些高度上游还没就绪（没同步到，或中间有缺口），跨过去回填只会把下游写成空的、"
                f"还标记成已处理，之后补不回来。"
                f"请把 block_end 改成不超过 {source_ready:,}，或者不填 block_end（自动追到最新）。"
            )

        # target 表必须存在。注意不能只看 _block_table_meta：它对 L1 表和"根本没这张表"
        # 都返回 None，打错表名会被当成 L1 照跑，然后每块都 PLUGIN_FAILED（实测如此）。
        _assert_table_exists(self.target_table, "target ")

        t_all = time.monotonic()
        trigger_sources = self._trigger_sources()
        is_l2 = _block_table_meta(self.target_table) is not None  # 查一次，两段复用
        full_bundles, block_ranges = _split_bundle_range(block_start, block_end)

        n_batched = (full_bundles[1] - full_bundles[0] + 1) * BUNDLE_SIZE if full_bundles else 0
        n_tail = sum(hi - lo + 1 for lo, hi in block_ranges)
        if not n_batched:      # 整段不满一批 → 全部逐块
            how = f"整段 {n_tail:,} 块一块一块补（慢，不够一批）"
        elif n_tail:
            how = f"{n_batched:,} 块成批补（快），首尾零头 {n_tail:,} 块一块一块补（慢）"
        else:
            how = f"{n_batched:,} 块全部成批补（快）"
        origin_note = f"，起始高度 {origin:,}" if origin else ""
        print(f"[backfill] {self.target_table} ← {', '.join(self._source_names())}"
              f"（上游就绪到 {source_ready:,}{origin_note}）| "
              f"高度 [{block_start:,}, {block_end:,}] 共 {block_end - block_start + 1:,} 块：{how}",
              flush=True)

        # 两段共用的 config / handler（收尾重试还要拿它们再跑一次失败的那些）
        bundle_config = BlockBundleCallConfigTemplate(triggerSources=trigger_sources)
        bundle_handler = self._make_bundle_write_handler(is_l2)
        make_handler = self._block_handler_factory(is_l2)

        # 整 bundle 段：走现成的 bundle 回填（失败收集进 summary、进度打印）
        # retry=0：不在中途重试，失败的攒到最后统一扫（见 RETRY_ROUNDS）
        bundle_summary = None
        if full_bundles is not None:
            fb, lb = full_bundles
            bundle_summary = backfill_block_bundles(
                fb, lb, bundle_config, bundle_handler,
                retry=0, retry_later=True,
                progress=progress,   # timeout 不暴露：worker 默认（服务端最大，当前 8h）
            )

        # 首尾零头：block task（worker 在线读），按 BATCH 分段；不 fail-fast，收集失败
        tail_done = 0
        tail_failures = []
        tail_written = 0
        failed_triples = {}   # height -> triple，留给收尾重试（重新 scan 一遍不划算）
        if block_ranges:
            chain = self._chain()
            total_tail = sum(hi - lo + 1 for lo, hi in block_ranges)
            t0 = time.monotonic()
            first_batch = bundle_summary is None   # 前面没跑过 bundle 段 → 这批是整段的第一批
            for lo, hi in block_ranges:
                for c in range(lo, hi + 1, BATCH):
                    triples = _fetch_block_triples(chain, c, min(hi, c + BATCH - 1))
                    if triples:
                        # timeout 默认 None = 服务端最大；第一批的第一块失败即中止（试跑校验）
                        d, f, w = run_blocks(triples, trigger_sources, make_handler,
                                             retry=0, fail_fast=False,
                                             abort_if_first_fails=first_batch)
                        first_batch = False
                        tail_done += d
                        tail_failures += f
                        tail_written += w
                        by_height = {t["height"]: t for t in triples}
                        for h, _c, _m in f:
                            failed_triples[h] = by_height[h]
                        _print_tail_progress(tail_done + len(tail_failures), total_tail, t0)

        # —— 收尾统一重试 ——（见 RETRY_ROUNDS 的注释：为什么不在中途重试）
        retry_rounds = 0
        retry_recovered = 0
        for rnd in range(1, RETRY_ROUNDS + 1):
            bad_bundles = list(bundle_summary.failed_bundles) if bundle_summary else []
            bad_blocks = [failed_triples[h] for h in sorted(failed_triples)]
            if not bad_bundles and not bad_blocks:
                break
            n_bad = len(bad_bundles) * BUNDLE_SIZE + len(bad_blocks)
            print(f"[backfill] ── 自动重试 第 {rnd}/{RETRY_ROUNDS} 轮 ──", flush=True)
            print(f"[backfill] 刚才有 {n_bad:,} 块没跑成，先歇 {RETRY_WAIT_S}s 再单独重试这些"
                  f"（已经成功的不会重跑；重复写也是幂等的）", flush=True)
            time.sleep(RETRY_WAIT_S)
            retry_rounds = rnd
            if bad_bundles:
                # 只重跑失败的那几个 bundle（不连续，所以走 run_bundle_ids 而不是区间版）。
                sub = run_bundle_ids(
                    bad_bundles, bundle_config, bundle_handler,
                    retry=0, progress=progress, retry_later=(rnd < RETRY_ROUNDS))
                bundle_summary.merge_retry(sub)
            if bad_blocks:
                d, f, w = run_blocks(bad_blocks, trigger_sources, make_handler,
                                     retry=0, fail_fast=False)
                tail_done += d
                tail_written += w
                tail_failures = list(f)
                still = {h for h, _c, _m in f}
                failed_triples = {h: t for h, t in failed_triples.items() if h in still}
            left = ((len(bundle_summary.failed_bundles) if bundle_summary else 0) * BUNDLE_SIZE
                    + len(failed_triples))
            retry_recovered += n_bad - left
            if left:
                tail = "，进下一轮" if rnd < RETRY_ROUNDS else "，重试次数用完了，见下方汇总"
                print(f"[backfill] 第 {rnd}/{RETRY_ROUNDS} 轮完：救回 {n_bad - left:,} 块，"
                      f"还剩 {left:,} 块没跑成{tail}", flush=True)
            else:
                print(f"[backfill] 第 {rnd}/{RETRY_ROUNDS} 轮完：救回 {n_bad:,} 块，"
                      f"全部补齐 ✓", flush=True)
                break

        result = BackfillResult(
            bundle_summary=bundle_summary, tail_done=tail_done,
            tail_failures=tail_failures, tail_written_rows=tail_written,
            block_start=block_start, block_end=block_end, target_table=self.target_table,
            retry_rounds=retry_rounds, retry_recovered_blocks=retry_recovered,
            wall_seconds=time.monotonic() - t_all)
        print(result, flush=True)   # 自动打印汇总；返回值留给需要程序化判断的调用方
        return result

    def _chain(self):
        """blocks 从 source 来，取第一个 source 的链（决定 scan 哪个 chain.block.<链>）。

        结果缓存在实例上：`_origin_height` 每次都要用它拼 `chain.block.<链>`，一条 pipeline
        的链不会中途换，没必要反复打 meta RPC。
        """
        if self._chain_id is None:
            name = self._source_names()[0]
            meta = _block_table_meta(name)
            if not meta:
                raise RuntimeError(f"source {name} 不是 block 表，取不到 chain")
            self._chain_id = meta["chain_id"]
        return self._chain_id

    def _origin_height(self) -> int:
        """这条 pipeline 的【最低可处理高度】= 相关各表 start_height 取 **max**。

        取 max 而不是 target 一家的，因为低于任何一方的起点都跑不通，三方都得让路：
          - **target**：低于它的高度写不进去，服务端逐块拒（QueryRejected）；
          - **各上游（trigger + depends）**：那些高度上游按定义就没有数据，硬跑等于拿空数据
            算出结果、还把该高度标记成已处理——和跨过上游的洞回填是同一类错误；
          - **`chain.block.<链>`**：逐块补要从它 scan 三元组，低于它的高度 scan 是空的，
            `_catch_up` 会当成"上游缺块"直接 raise 把整条管道打挂。

        今天多数表是 0（那这个函数就返回 0，行为和以前一样），但不是全部，也不保证以后是。

        取完 max 顺便提醒一句 **target 起点配低了** 的情况（比如 target 配 0、上游是
        25723889）：低的那一段永远补不上，target 的 `_height` 就从 origin 起头，而服务端
        算共识时会拿它和 target 自己的 start_height 比（`store/height.go`），发现起点有洞
        →**判定这张表没有共识**。下游拿它当 depends 就永远等不到水位。这是个纯配置问题，
        SDK 只能提醒，改不了（改 start_height 要空表，且 proxy 目前不路由那个 RPC）。
        """
        names = [self.target_table] + self._upstream_names()
        try:
            names.append(f"chain.block.{self._chain()}")
        except RuntimeError:
            pass      # source 不是 block 表（L1 pipeline），本来也不逐块 scan
        origin = max(_start_height(n) for n in names)

        if origin and not self._warned_low_target_start:
            target_start = _start_height(self.target_table)   # 上面刚查过，走缓存
            # L1 target 没有 `_height`、也没有共识这回事，不提醒
            if origin > target_start and _block_table_meta(self.target_table) is not None:
                self._warned_low_target_start = True
                print(f"[pipeline] ⚠ {self.target_table} 的起始高度是 {target_start:,}，"
                      f"但这条 pipeline 最低只能处理到 {origin:,}（上游起点更高）。"
                      f"[{target_start:,}, {origin - 1:,}] 这段永远不会有数据，"
                      f"而服务端算共识时会认为这张表起点有洞、判定它没有共识——"
                      f"下游拿它当 depends 会一直等不到水位。"
                      f"正确做法是把 {self.target_table} 的 start_height 也设成 {origin:,}"
                      f"（只能在表还空着的时候改）。", flush=True)
        return origin

    def _block_handler_factory(self, is_l2):
        """返回 make_handler(block) —— L2 写块表（handler 带该块）；L1 写普通表（透传 condition）。"""
        if is_l2:
            return lambda blk: BlockTableWriteHandler(
                targetTable=self.target_table, block=blk)
        cond = self.condition
        return lambda blk: NormalTableWriteHandler(
            targetTable=self.target_table, condition=cond)

    def _catch_up(self, chain, trigger_sources, make_handler):
        """block 回填补齐——【洞驱动】模型（见 docs/pipeline-plan.md §2/§3）。

        每一轮：读 target `_height` 全量区间 → 算出 `[起始高度, source共识]` 里**还没覆盖**的
        洞 → 从最小的洞开始按 BATCH 逐段补，已覆盖的段整段跳过。补满 `RESCAN_S` 秒就回到轮首
        **重扫一次**，所以别人（backfill / 另一条 update）在这期间补掉的部分下一轮就不在洞里
        了 —— 这就是"backfill 和 update 能同时跑"的依据，两边不会互相重复。

        提交是**同步**的：run_blocks 返回即代表这批真做完了、失败会 raise。本轮自己补过的段
        额外记在 `self_done` 里一起算进"已覆盖"：正常情况下它和重扫读回来的 `_height` 是一样
        的（处理过的块都会登记），但万一某块登记不上，只认 `_height` 就会每轮都回头补同一个
        洞、原地打转（旧的本地游标模型不会有这问题）——记一笔就保证了本轮只进不退。
        没洞了 = 追平上游 → 转实时。

        进度自动打印：进来先摊开当前高度分布（待补洞 / source latest / 待补量），之后每隔
        PROGRESS_INTERVAL_S 秒打一行 cursor 位置 + ETA，追平时打一行收尾。
        """
        t0 = time.monotonic()
        tick = _Ticker()
        header = False
        done = 0                                 # 本次 catch-up 一共真补了多少块
        self_done = []                           # 本轮自己补过的段（防原地打转，见 docstring）
        origin = self._origin_height()           # 起始高度：洞只在它之上找（查一次，不会变）
        while True:
            latest = self._ready_height()   # 上游（含 depends）能到哪，实时在涨、每轮重读
            # latest < origin 时 `_missing_ranges` 自然返回空（区间是空的），不用特判
            holes = _missing_ranges(_covered_intervals(self.target_table) + self_done,
                                    origin, latest)
            if not header:                       # 首轮才打（洞已含别人补掉的修正）
                _print_update_header(self.target_table, self._source_names(), holes, latest,
                                     depends=self.depends, origin=origin)
                header = True
            if latest < origin:
                # 上游连起始高度那块都还没处理 → 没有任何可补的高度，别去 scan（scan 空了会
                # 被当成"上游缺块"raise）。header 已经打过了，这里补一句真正的原因——不然
                # 用户看到的是"没有空洞"，会以为已经追平。
                print(f"[update][补块] （确切说是：上游还没处理到起始高度 {origin:,}，"
                      f"现在才 {latest:,}，这之间没有任何存在的高度）", flush=True)
                return
            if not holes:                        # 没洞了 = 追平上游 → catch-up 结束
                print(f"[update][补块] 已追平 source（高度 {latest:,}，按 `_height` 实际登记"
                      f"判定，不是本地游标）→ 转【实时】", flush=True)
                return
            todo = sum(hi - lo + 1 for lo, hi in holes)
            deadline = time.monotonic() + RESCAN_S
            for lo, hi in holes:
                cursor = lo - 1                  # 洞是闭区间，从 lo 这一块开始补
                while cursor < hi:
                    top = min(hi, cursor + BATCH)
                    triples = _fetch_block_triples(chain, cursor + 1, top)
                    if not triples:
                        # chain.block 本应无洞：空 = scan 异常/上游缺块，别静默停
                        raise RuntimeError(
                            f"catch-up: chain.block.{chain} 在 [{cursor + 1}, {top}] 无块"
                            f"（source latest={latest}），疑似 scan 异常或上游缺块")
                    run_blocks(triples, trigger_sources, make_handler)  # 同步；失败即 raise 停
                    done += top - cursor
                    if self_done and self_done[-1][1] >= cursor:   # 和上一段接上就合并
                        self_done[-1] = (self_done[-1][0], top)
                    else:
                        self_done.append((cursor + 1, top))
                    cursor = top
                    if tick.due():
                        _print_catch_up_progress(cursor, done, todo, t0)
                    if time.monotonic() >= deadline:
                        break                    # 到点了 → 回轮首重扫（别人可能补了一大段）
                if time.monotonic() >= deadline:
                    break

    def _blocks(self, sub):
        """从 Subscribe 出 Block：单 trigger 且无 depends 直接消费；否则走 Aligned 对齐。"""
        if len(self._source_names()) > 1 or self.depends:
            from blockdb import Aligned  # 懒导入
            aligned = Aligned(sub, loose_align=self._source_names(),
                              strict_align=self.depends)
            yield from aligned.listen()
        else:
            for _table_id, block in sub.listen():
                yield block

    def _idle_status(self, idle_s):
        """实时段一直没块可处理时，打一行「在等谁」。**只打日志，不做任何动作。**

        没块可处理是**正常状态**：上游没往前走、或者上游那些高度是 bundle 写的（bundle
        写按设计不发订阅事件，只有新鲜块才发），实时段就该一直等着，等下一个真事件。
        中间落下的高度**不由 update 补**——那是 backfill 的活（见 update 的 docstring）。

        以前这种情况是一行都不打，看着和卡死一模一样；现在把「每个上游到哪了、target
        到哪了」摊开，一眼能看出是谁没动。
        """
        try:
            heights = _upstream_heights(self._upstream_names())
        except Exception as e:   # noqa: BLE001 —— 打日志失败不该拖垮管道
            print(f"[update][实时] 空闲自查没查成（{type(e).__name__}: {e}），继续等新块",
                  flush=True)
            return
        parts = "、".join(f"{n}={h:,}" for n, h in heights.items())
        mins = max(1, int(idle_s // 60))
        print(f"[update][实时] 过去 {mins} 分钟没有新块可处理（正常，等下一个订阅事件）。"
              f"上游共识高度：{parts}", flush=True)

    def _subscribe_and_process(self, make_handler, lookback_s, *, max_blocks=None, origin=0):
        """起订阅（start_at = now - lookback），每来一个 block 提交一个 block task。

        低于 `origin`（起始高度）的块直接丢掉：那些高度按定义不存在，提交上去每一个都会被
        服务端拒（QueryRejected）。正常情况下实时段收到的都是最新块、远高于起点，碰不到这条；
        但 target 的 start_height 要是设在了上游当前高度**之前**没走完的位置（比如新表刚配好
        起点、上游还在往那儿追），实时段就会一直提交注定失败的 task，除了刷错误日志什么也没干。

        **进了实时就一直实时**：订阅流断了由 blockdb `Subscribe` 自己退避重连；没块来就
        等着。**不会因为落后而退回补块**——落下的高度由用户自己 backfill 补（定稿：实时段
        只认订阅事件，来一个处理一个，中间的洞不归它管）。

        返回 True 只有一种情况：max_blocks 跑满（测试用）。返回 False = 订阅侧彻底结束了
        （被 close / 收块线程抛异常），请上层重新订阅。

        为什么要开一个线程收 block：主线程直接 `for block in 订阅流` 的话，没块来就永远
        阻塞在那，一行状态都打不出来，和卡死没法区分。改成后台线程往队列里塞，主线程
        `get(timeout=IDLE_CHECK_S)`，空转一轮就打一行「在等谁」（见 _idle_status）。
        """
        from blockdb import Subscribe  # 懒导入

        start_at = _now_epoch_minus(lookback_s)
        watched = self._upstream_names()   # 去重后的 trigger + depends（两栖表只订一次）
        print(f"[update][实时] 订阅 {', '.join(watched)}"
              f"（从 {int(lookback_s // 60)} 分钟前起，重叠窗口幂等兜底），逐块处理中…"
              f"（{int(IDLE_CHECK_S // 60)} 分钟没块会打一行状态说明在等谁）",
              flush=True)
        sub = Subscribe(tables=watched, start_at=start_at)
        if not hasattr(sub, "close"):
            # 旧 blockdb-py 的 Subscribe：流一断就 return（不重连），也没法从别的线程叫停。
            # 那样实时段会跟着上游一起退出，静默得很——宁可开跑前就报清楚。
            raise RuntimeError(
                "Pipeline.update 需要带自动重连的 blockdb-py（Subscribe 要有 close()）。"
                "当前装的是旧版：订阅流一断就当成收工，整条实时管道会跟着退出且不再恢复。"
                "请升级 blockdb-py 后重跑。")
        trigger_sources = self._trigger_sources()
        # 不限长度：限长的话主线程要走人时，塞不进去的 pump 线程会卡死在 put 上关不掉。
        # 实时一块一块来，堆不起来。
        inbox = queue.Queue()
        pump_error = []

        def _pump():
            """后台线程：把对齐后的 block 塞进队列。生成器只在这个线程里跑。"""
            try:
                for blk in self._blocks(sub):
                    inbox.put(blk)
            except BaseException as e:   # noqa: BLE001 —— 带回主线程报，别死在线程里
                pump_error.append(e)
            finally:
                inbox.put(_STREAM_END)

        pump = threading.Thread(target=_pump, name="blockx-subscribe", daemon=True)
        pump.start()
        n = 0
        skipped = 0          # 低于起始高度、直接丢掉的块数
        tick = _Ticker()
        try:
            while True:
                try:
                    block = inbox.get(timeout=IDLE_CHECK_S)
                except queue.Empty:
                    self._idle_status(IDLE_CHECK_S)   # 只打一行状态，不做动作
                    continue
                if block is _STREAM_END:
                    # Subscribe 自己会重连，走到这儿只剩两种：对齐/处理线程抛了异常，
                    # 或订阅被关了。都别就地退出整条管道，交给上层重新订阅。
                    if pump_error:
                        err = pump_error[0]
                        print(f"[update][实时] 订阅出错：{type(err).__name__}: {err}"
                              f" → {REALTIME_RESTART_WAIT_S}s 后重新订阅", flush=True)
                        # 线程里的栈不打就彻底丢了，排查全靠它
                        traceback.print_exception(type(err), err, err.__traceback__)
                    else:
                        print("[update][实时] 订阅结束 → 重新订阅", flush=True)
                    time.sleep(REALTIME_RESTART_WAIT_S)   # 别原地打转烧 CPU
                    return False
                triple = {
                    "id": getattr(block, "id", ""),
                    "height": getattr(block, "height", 0),
                    "timestamp": getattr(block, "timestamp", ""),
                }
                if origin and triple["height"] < origin:
                    skipped += 1
                    if tick.due():
                        print(f"[update][实时] 跳过高度 {triple['height']:,}（低于起始高度 "
                              f"{origin:,}，这些高度按定义不存在）；本次已跳过 {skipped:,} 块",
                              flush=True)
                    continue
                run_one_block(triple, trigger_sources, make_handler, timeout=None)
                n += 1
                if tick.due():
                    print(f"[update][实时] 已提交到高度 {triple['height']:,}"
                          f"（本次实时共 {n:,} 块）", flush=True)
                if max_blocks is not None and n >= max_blocks:
                    return True
        finally:
            # 关订阅要走 sub.close()（跨线程 cancel 掉 gRPC 流），不能 close 生成器：
            # 生成器正在 pump 线程里跑，主线程去 close 会撞 "generator already executing"。
            sub.close()
            pump.join(timeout=PUMP_JOIN_S)

    def update(self, *, l1_lookback_s=L1_LOOKBACK_S):
        """实时 + 开跑前的一次 block 补齐（见 docs/pipeline-plan.md §3）。**长驻，不会自己退出。**

        分两段，**单向**：
        1. 【补块】只在开跑时跑一次，把 target 追到上游共识（用 block task 逐块补）；
        2. 【实时】追平后转 Subscribe，**从此一直实时，不再回补块**。订阅流断了就重连；
           没块来就等着；来一个事件、对齐通过就处理一个高度，**哪怕它比上一个高出一大截**
           （中间那段是上游 bundle 写的、或上游停过——bundle 写按设计不发订阅事件）。

        **中间落下的高度不归 update 管**：上游怎么补的，下游就照样用 `pipe.backfill(...)`
        补一次。实时段要是回头去补洞，就会一边逐块慢补一边错过新事件，越补越落后。

        - L1 target：无高度进度，跳过补块直接进实时（start_at = now - l1_lookback_s，默认 20min）。

        全程自动打印状态：在补块还是实时、处理到哪个高度、闲着时在等谁。用户不用自己 print。
        """
        is_l2 = _block_table_meta(self.target_table) is not None
        make_handler = self._block_handler_factory(is_l2)

        if not is_l2:
            print("=" * 56, flush=True)
            print(f"[update] target = {self.target_table}（L1 普通表，无区块高度进度）", flush=True)
            print(f"[update] source = {', '.join(self._source_names())}", flush=True)
            print("[update] 无高度可续 → 跳过【补块】，直接进【实时】", flush=True)
            _print_submit_caveat(self.target_table)
            print("=" * 56, flush=True)
            while True:   # L1：长驻订阅；订阅侧彻底结束了就重订阅（没高度，补不了洞）
                if self._subscribe_and_process(make_handler, l1_lookback_s):
                    return   # 只有 max_blocks（测试）会走到这
                print("[update] 重新订阅…", flush=True)

        chain = self._chain()
        trigger_sources = self._trigger_sources()
        origin = self._origin_height()   # 补块和实时段共用（`_start_height` 有缓存，不多打 RPC）
        self._catch_up(chain, trigger_sources, make_handler)   # 只在开跑时补这一次
        while True:   # 之后永远实时：订阅侧彻底结束了就重新订阅，不回补块
            if self._subscribe_and_process(make_handler, REALTIME_SEAM_LOOKBACK_S,
                                           origin=origin):
                return   # 只有 max_blocks（测试）会走到这；生产里实时段不会"正常结束"
            print("[update] 重新订阅…（落下的高度请用 pipe.backfill 补，实时段不回头）",
                  flush=True)
