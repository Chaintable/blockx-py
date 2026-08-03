"""Pipeline — 上层封装（见 docs/pipeline-plan.md）。

对用户只暴露两个动词，隐藏 bundle / 集群 / slot / watch：
  - backfill(block_start, block_end=None): 历史批量回填（bundle 快 + 首尾 block 精确）。
  - update(...):                           实时 + 自带 block 回填（catch-up 补齐 → 追平转订阅）。

blockdb-py 懒导入：Pipeline 运行期要读 `_height` / 起订阅 / 查 meta，依赖 blockdb-py，
但不在 `import blockx` 时硬依赖（对齐 iceberg 的懒导入约定）。
"""

import time
from dataclasses import dataclass
from typing import Optional

from blockx._backfill import backfill_block_bundles, _fmt_duration
from blockx._block_backfill import run_blocks, run_one_block
from blockx._bundle import BUNDLE_SIZE, bundle_height_range
from blockx._call_config import BlockBundleCallConfigTemplate
from blockx._handler import (
    BlockBundleWriteResultHandlerTemplate,
    BlockWriteHandler,
    TableUpsertsResultHandler,
)

# —— update 编排常量（见 docs/pipeline-plan.md §1/§3；proxy 实测后可调）——
BATCH = 300                       # catch-up 每小批高度数（= scan 批 = 共识检查粒度）
REALTIME_SEAM_LOOKBACK_S = 5 * 60    # 追平转订阅：小窗重叠起点（幂等兜底）
L1_LOOKBACK_S = 20 * 60              # L1 target 无高度进度 → 默认回看
FALLBACK_LAG = 5                     # 实时中落后超过它 → 回 catch-up 并行补


def _table_name(t) -> str:
    return getattr(t, "name", t) if t is not None else ""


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


def _block_table_meta(table_name):
    """查一张表是不是 L2 block 表，是则返回其 block_table 元信息，否则 None。

    返回 `{id, type, chain_id}`（L2 block 表，type ∈ state/event…，chain_id 是所在链）；
    普通 L1 表返回 None。走 blockdb-py 的 `BlockMetaService.GetBlockTable`——这是内部进阶
    接口（SDK 未开公共入口），先从 `_grpc_client` 取；blockdb-py 将来暴露公共 meta accessor
    再切换。

    L1 判定：GetBlockTable 对非 block 表返回 NOT_FOUND → None（proxy 实测确认：L1 表
    `address.address_received_nft.eth` 返回 `NOT_FOUND: block table ... not found`；
    L2 `chain.block.op` 返回 `{id, type:'event', chain_id:'op'}`）。空 id 也兜底当 L1。
    """
    import grpc  # blockdb-py 的错误码判定
    from blockdb._grpc_client.blockdb import get_block_table  # 内部 meta 入口

    try:
        meta = get_block_table(table_name)
    except grpc.RpcError as e:  # noqa: PERF203
        if e.code() == grpc.StatusCode.NOT_FOUND:
            return None  # 不是 block 表 → L1 普通表
        raise
    bt = (meta or {}).get("block_table") or {}
    return bt if bt.get("id") else None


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
    rows = Table(table).scan(sql)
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

    读 `_height` `order by block_height_start asc, limit 1` → `block_height_end`；无行 → 0
    （target 空 → 从 0 = 区块开始 起）。与 blockdb-py Aligned 的共识算法一致：从共识+1 续，
    任何 gap 一定被填，不漏块（见 docs/pipeline-plan.md §2）。
    """
    from blockdb import Table  # 懒导入：运行期依赖 blockdb-py

    rows = Table(f"{table_name}._height").filter_rows(
        filters="", order_by="block_height_start asc", limit=1)
    return int(rows[0].get("block_height_end", 0)) if rows else 0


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

    @property
    def ok(self) -> bool:
        bundle_ok = self.bundle_summary is None or self.bundle_summary.ok
        return bundle_ok and not (self.tail_failures or [])

    @property
    def written_rows(self) -> int:
        """整段落库总行数 = bundle 段 + 首尾 block 段。"""
        bundle_written = getattr(self.bundle_summary, "written_rows", 0) if self.bundle_summary else 0
        return int(bundle_written) + int(self.tail_written_rows)

    def __str__(self) -> str:
        return (f"BackfillResult(ok={self.ok}, written_rows={self.written_rows}, "
                f"bundle={self.bundle_summary}, tail_done={self.tail_done}, "
                f"tail_written={self.tail_written_rows}, tail_failures={self.tail_failures or []})")


@dataclass
class Trigger:
    """一个触发源：源表 + 要跑的函数 + 位置参数（+ 可选预过滤 operator）。

    func 接受 callable / Function / functionId 字符串；或用 code 传源码串
    （二选一，透传给底层 _resolve_func）。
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
        depends:      严格依赖的上游表（只用于 update 的 Aligned 对齐；backfill 不用）。
        condition:    可选，仅写 L1 普通表时有意义，透传给 TableUpsertsResultHandler。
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

    # ---- 内部 ----
    def _trigger_sources(self) -> list:
        return [
            t._to_source() if isinstance(t, Trigger) else dict(t)
            for t in self.triggers
        ]

    def _source_names(self) -> list:
        return [_table_name(s.get("table")) for s in self._trigger_sources()]

    def _make_bundle_write_handler(self, is_l2):
        """bundle 段写入 handler（is_l2 由调用方查一次传入，避免重复查 meta）：
        L2 → `BlockBundleWriteResultHandlerTemplate`（condition 对 L2 无意义，忽略）；
        L1 → `TableUpsertsResultHandler`（透传 condition）。"""
        if is_l2:
            return BlockBundleWriteResultHandlerTemplate(targetTable=self.target_table)
        return TableUpsertsResultHandler(
            targetTable=self.target_table, condition=self.condition)

    # ---- 动词 ----
    def backfill(self, block_start, block_end=None, *,
                 use_spark=False, progress=None):
        """历史批量回填 [block_start, block_end]（闭区间，区块高度）。

        - block_end 不填 → 读 source 严格共识（多 source 取 min，见 _source_latest_height）。
        - **精确到高度**：整段 bundle 用 bundle task 跑（快）；首/尾不满一个 bundle 的零头
          用 block task 跑（慢但精确，不会多算 [start,end] 之外的高度）。见 _split_bundle_range。
        - **并发/重试/timeout 不暴露给用户**：现用内部默认。timeout 一律 None = worker 默认
          （即服务端最大，当前部署 8h），Pipeline 不给用户设。TODO（大改，见 docs/pipeline-plan.md）：
          并发改成"抢到 slot 就多跑、抢不到退避"的自适应（不给固定 K）。

        返回 BackfillResult（bundle 段 BackfillSummary + 首尾 block 段统计）。
        """
        if block_end is None:
            block_end = _source_latest_height(self._source_names())
        if block_end < block_start:
            raise ValueError(f"block_end({block_end}) < block_start({block_start})")

        trigger_sources = self._trigger_sources()
        is_l2 = _block_table_meta(self.target_table) is not None  # 查一次，两段复用
        full_bundles, block_ranges = _split_bundle_range(block_start, block_end)

        # 整 bundle 段：走现成的 bundle 回填（失败收集进 summary、进度打印）
        bundle_summary = None
        if full_bundles is not None:
            fb, lb = full_bundles
            config = BlockBundleCallConfigTemplate(triggerSources=trigger_sources)
            bundle_summary = backfill_block_bundles(
                fb, lb, config, self._make_bundle_write_handler(is_l2),
                use_spark=use_spark, progress=progress,   # timeout 不暴露：worker 默认（服务端最大，当前 8h）
            )

        # 首尾零头：block task（worker 在线读），按 BATCH 分段；不 fail-fast，收集失败
        tail_done = 0
        tail_failures = []
        tail_written = 0
        if block_ranges:
            chain = self._chain()
            make_handler = self._block_handler_factory(is_l2)
            total_tail = sum(hi - lo + 1 for lo, hi in block_ranges)
            t0 = time.monotonic()
            for lo, hi in block_ranges:
                for c in range(lo, hi + 1, BATCH):
                    triples = _fetch_block_triples(chain, c, min(hi, c + BATCH - 1))
                    if triples:
                        d, f, w = run_blocks(triples, trigger_sources, make_handler,
                                             fail_fast=False)   # timeout 默认 None = 服务端最大
                        tail_done += d
                        tail_failures += f
                        tail_written += w
                        _print_tail_progress(tail_done + len(tail_failures), total_tail, t0)

        return BackfillResult(
            bundle_summary=bundle_summary, tail_done=tail_done,
            tail_failures=tail_failures, tail_written_rows=tail_written)

    def _chain(self):
        """blocks 从 source 来，取第一个 source 的链（决定 scan 哪个 chain.block.<链>）。"""
        name = self._source_names()[0]
        meta = _block_table_meta(name)
        if not meta:
            raise RuntimeError(f"source {name} 不是 block 表，取不到 chain")
        return meta["chain_id"]

    def _block_handler_factory(self, is_l2):
        """返回 make_handler(block) —— L2 写块表（handler 带该块）；L1 写普通表（透传 condition）。"""
        if is_l2:
            return lambda blk: BlockWriteHandler(targetTable=self.target_table, block=blk)
        cond = self.condition
        return lambda blk: TableUpsertsResultHandler(
            targetTable=self.target_table, condition=cond)

    def _catch_up(self, chain, trigger_sources, make_handler):
        """block 回填补齐——【本地游标】模型（见 docs/pipeline-plan.md §2/§3）。

        `cursor` = 本地进度（正在回填到哪），只前进。提交是**同步**的：run_blocks 返回即代表
        这批真做完了、失败会 raise——所以**不判"写没写进 _height"、不 sleep、不设 stuck-guard**。
        每批只拿 target 共识做一件事：**若 target 被别人 backfill 顶到比 cursor 更高，就跳过那段**
        （cursor 跳到 target）；target 更小（异步滞后 / 自己刚写的还没进 _height）一律忽略。
        """
        cursor = _consensus_height(self.target_table)   # 从 target 现有共识起（初始计划起点）
        while True:
            latest = _source_latest_height(self._source_names())   # 上游能到哪（实时在涨，每批重读）
            target_h = _consensus_height(self.target_table)         # target 现在到哪
            if target_h > cursor:                # 别人 backfill 把 target 顶过我了 → 跳过那段
                cursor = target_h
            if cursor >= latest:                 # 追平上游 → catch-up 结束
                return
            hi = min(latest, cursor + BATCH)
            triples = _fetch_block_triples(chain, cursor + 1, hi)
            if not triples:
                # chain.block 本应无洞：空 = scan 异常/上游缺块，别静默停
                raise RuntimeError(
                    f"catch-up: chain.block.{chain} 在 [{cursor + 1}, {hi}] 无块"
                    f"（source latest={latest}），疑似 scan 异常或上游缺块")
            run_blocks(triples, trigger_sources, make_handler)   # 同步；失败即 raise 停
            cursor = hi                          # 本地游标推进（不看 target._height 刷没刷）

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

    def _subscribe_and_process(self, make_handler, lookback_s, *,
                               max_blocks=None, break_if_lag=False):
        """起订阅（start_at = now - lookback），每来一个 block 提交一个 block task。

        break_if_lag: 落后 source 超过 FALLBACK_LAG → 返回 False（上层回 catch-up 并行补）。
        max_blocks:   处理这么多块后返回 True（测试用；生产传 None 长驻）。
        """
        from blockdb import Subscribe  # 懒导入

        start_at = _now_epoch_minus(lookback_s)
        sub = Subscribe(tables=(self._source_names() + self.depends), start_at=start_at)
        trigger_sources = self._trigger_sources()
        blocks = self._blocks(sub)   # 生成器，退出时要 close 掉底层订阅 gRPC 流
        n = 0
        try:
            for block in blocks:
                triple = {
                    "id": getattr(block, "id", ""),
                    "height": getattr(block, "height", 0),
                    "timestamp": getattr(block, "timestamp", ""),
                }
                run_one_block(triple, trigger_sources, make_handler, timeout=None)
                n += 1
                if max_blocks is not None and n >= max_blocks:
                    return True
                if break_if_lag and (
                    _source_latest_height(self._source_names())
                    - _consensus_height(self.target_table) > FALLBACK_LAG
                ):
                    return False
            return True
        finally:
            blocks.close()  # 传 GeneratorExit 关掉 sub.listen() 的订阅流，避免泄漏

    def update(self, *, l1_lookback_s=L1_LOOKBACK_S):
        """实时 + 自带 block 回填（见 docs/pipeline-plan.md §3）。长驻运行。

        - L2 target：catch-up（共识补齐、只用 block）追到追平 → 转 Subscribe 实时；实时落后太多
          （> FALLBACK_LAG）则回 catch-up 并行补。
        - L1 target：无高度进度，直接 Subscribe（start_at = now - l1_lookback_s，默认 20min），
          跳过 catch-up。
        """
        is_l2 = _block_table_meta(self.target_table) is not None
        make_handler = self._block_handler_factory(is_l2)

        if not is_l2:
            self._subscribe_and_process(make_handler, l1_lookback_s)  # L1：长驻订阅
            return

        chain = self._chain()
        trigger_sources = self._trigger_sources()
        while True:
            self._catch_up(chain, trigger_sources, make_handler)   # 补到追平
            caught = self._subscribe_and_process(
                make_handler, REALTIME_SEAM_LOOKBACK_S, break_if_lag=True)
            if caught:
                return  # 订阅流自然结束（生产不会）→ 收尾
            # caught is False：落后太多 → 回 catch-up 并行补，再进实时
