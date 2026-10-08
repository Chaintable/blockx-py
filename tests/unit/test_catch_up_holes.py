"""洞驱动 catch-up 的逻辑测试（不连后端，全靠桩）。

验两件事：
  1. `_missing_ranges` 算的待补清单对不对（底部洞 / 中段洞 / 已覆盖 / 越界 / 碎片 …）；
  2. `Pipeline._catch_up` 真提交的高度区间对不对 —— 尤其"跑着跑着别人（backfill）把
     `_height` 补了一大段，下一轮要跳过它"这个 backfill + update 同时跑的场景。

桩把后端行为也模拟进来了：每提交一批，`_height` 就登记该区间并**与相邻区间合并**
（服务端实测行为：处理过的块都会登记，相邻段会合并成极大区间）。

跑法：`python3 test/test_catch_up_holes.py`（或 pytest）。test/ 在 .gitignore 里，不进 git。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _pipeline as P


# ---------------------------------------------------------------- _missing_ranges

def _mr(covered, lo, hi):
    return P._missing_ranges(covered, lo, hi)


def test_empty_height_table():
    """`_height` 一行没有（空表 / 从没写过）→ 整段都要补。"""
    assert _mr([], 0, 1000) == [(0, 1000)]


def test_bottom_hole_is_not_skipped():
    """回归 eth 实测的坑：最小一段是 [12518, 204440]，0..12517 从没处理过。

    旧的"第一段区间右端"返回 204440（把底部的洞当成已处理，永远补不上）；
    洞驱动必须把 [0, 12517] 列成第一个待补段。
    """
    assert _mr([(12518, 204440)], 0, 300000) == [(0, 12517), (204441, 300000)]


def test_first_interval_covers_origin():
    """第一段从 0 起 → 起点就是它的右端 +1（等价于"取第一个区间的 end"）。"""
    assert _mr([(0, 500)], 0, 1000) == [(501, 1000)]


def test_middle_covered_range_is_skipped():
    """[0,30000] 和 [40000,50000] 都有了 → 补 30001..39999，跳过 40000..50000，再从 50001 补。"""
    holes = _mr([(0, 30000), (40000, 50000)], 0, 60000)
    assert holes == [(30001, 39999), (50001, 60000)]
    assert not any(lo <= 45000 <= hi for lo, hi in holes)   # 已覆盖段一块都不在待补里


def test_fully_covered():
    """已经覆盖到上游共识 → 没洞 → catch-up 结束、转实时。"""
    assert _mr([(0, 1000)], 0, 1000) == []


def test_covered_beyond_ceiling():
    """别人补得比上游共识还高（或实时腿在头部写过）→ 天花板以上的不算，也不报错。"""
    assert _mr([(0, 5000)], 0, 1000) == []
    assert _mr([(0, 100), (900, 5000)], 0, 1000) == [(101, 899)]


def test_many_fragments():
    """碎片化 `_height`（eth 实测 8000+ 段）：洞就是碎片之间的缝。"""
    assert _mr([(0, 10), (12, 12), (15, 20), (25, 25)], 0, 30) == [
        (11, 11), (13, 14), (21, 24), (26, 30)]


def test_unsorted_overlapping_adjacent_input():
    """输入乱序 / 重叠 / 首尾相接都要能归一，别算出负长度或重复段。"""
    assert _mr([(50, 80), (0, 20), (10, 30), (31, 49)], 0, 100) == [(81, 100)]


def test_single_block_hole():
    """只缺一块（实时腿漏掉的那种）→ 单点洞。"""
    assert _mr([(0, 99), (101, 200)], 0, 200) == [(100, 100)]


def test_ceiling_below_covered():
    """上游共识比已覆盖的还低（上游刚起步 / 回退）→ 没洞可补，不能算出反向区间。"""
    assert _mr([(0, 1000)], 0, 500) == []
    assert _mr([], 0, -1) == []


# ---------------------------------------------------------------- 桩

class _FakeHeight:
    """可变的 `_height` 桩：自己写的会登记进去，还能脚本化插入"别人补的"。

    Args:
        initial:  一开始就有的区间。
        external: {第几次重扫: [(lo, hi), ...]} —— 模拟另一个进程（backfill）在这期间补的。
    """

    def __init__(self, initial=(), external=None):
        self.ivs = []
        self.external = dict(external or {})
        self.scans = 0
        for lo, hi in initial:
            self.add(lo, hi)

    def add(self, lo, hi):
        """登记 [lo, hi] 并与相邻/重叠区间合并（服务端 HeightManager 的行为）。"""
        merged = []
        for s, e in sorted(self.ivs + [(lo, hi)]):
            if merged and s <= merged[-1][1] + 1:
                merged[-1] = (merged[-1][0], max(merged[-1][1], e))
            else:
                merged.append((s, e))
        self.ivs = merged

    def scan(self, _table):
        self.scans += 1
        for lo, hi in self.external.get(self.scans, []):
            self.add(lo, hi)
        return list(self.ivs)


def _run_catch_up(height, latest, *, rescan_s=0, batch=300):
    """跑 `_catch_up`，返回它实际提交的高度区间 [(lo, hi), ...]。

    rescan_s=0 → 每提交一批就回轮首重扫（把"重扫"压到每批，方便断言）。
    """
    submitted = []
    saved = (P._covered_intervals, P._fetch_block_triples, P.run_blocks, P.BATCH, P.RESCAN_S,
             P._start_height)

    def _fake_run_blocks(triples, *_a, **_kw):
        lo, hi = triples[0]["height"], triples[-1]["height"]
        submitted.append((lo, hi))
        height.add(lo, hi)          # 后端登记：处理过的块都会进 `_height`
        return (len(triples), [], 0)

    P._covered_intervals = height.scan
    P._fetch_block_triples = lambda _chain, lo, hi: [
        {"id": f"b{h}", "height": h, "timestamp": ""} for h in range(lo, hi + 1)]
    P.run_blocks = _fake_run_blocks
    P.BATCH, P.RESCAN_S = batch, rescan_s
    # `_catch_up` 里的 `_origin_height()` 会去查建表时定的起始高度（要连后端）。这些用例
    # 说的都是"起点为 0 的表"，所以直接桩成 0；起点不为 0 的语义有 test_start_height 那边管。
    P._start_height = lambda _name: 0

    pipe = P.Pipeline(sources=[{"table_id": "chain.event.eth"}], target="t.tt.eth")
    pipe._ready_height = latest if callable(latest) else (lambda: latest)
    try:
        pipe._catch_up("eth", [], lambda _blk: None)
    finally:
        (P._covered_intervals, P._fetch_block_triples, P.run_blocks,
         P.BATCH, P.RESCAN_S, P._start_height) = saved
    return submitted


# ---------------------------------------------------------------- _catch_up

def test_catch_up_starts_at_zero_when_bottom_hole():
    """eth 现状：`_height` = [12518, 204440]，上游 205000。

    必须从 0 开始补（不是从 204441 续），中间 12518..204440 整段跳过。
    """
    got = _run_catch_up(_FakeHeight([(12518, 204440)]), 205000, batch=5000)
    assert got[:3] == [(0, 4999), (5000, 9999), (10000, 12517)]   # 从 0 起，止于洞的右端
    assert not any(lo <= 100000 <= hi for lo, hi in got)          # 已覆盖段一块没提交
    assert got[3:] == [(204441, 205000)]                          # 接着补上面那个洞


def test_catch_up_picks_up_others_backfill():
    """自己补到 9，别人 backfill 把 `_height` 顶到 10000 → 下一轮从 10001 接着补。"""
    got = _run_catch_up(_FakeHeight(external={2: [(0, 10000)]}), 10500, batch=10)
    assert got[0] == (0, 9)                        # 第 1 批：空表 → 从 0 补
    assert got[1] == (10001, 10010)                # 重扫后直接跳到 10001
    assert all(lo > 10000 for lo, _hi in got[1:])  # 别人补过的一块都不重复


def test_catch_up_skips_middle_and_continues():
    """再进一步：后来发现 [0,30000]、[40000,50000] 都有了。

    → 从 30001 补到 39999，跳过 40000..50000，再从 50001 补到上游。
    """
    got = _run_catch_up(
        _FakeHeight([(0, 10000)], external={2: [(0, 30000), (40000, 50000)]}),
        60000, batch=10000)
    assert got[0] == (10001, 20000)                 # 第 1 轮从 10001 补
    assert got[1] == (30001, 39999)                 # 重扫后跳到 30001，止于洞的右端
    assert got[2] == (50001, 60000)                 # 跳过 40000..50000
    assert not any(lo <= 45000 <= hi for lo, hi in got)


def test_catch_up_returns_when_no_holes():
    """没洞 → 一块都不提交，直接返回（转实时）。"""
    assert _run_catch_up(_FakeHeight([(0, 10000)]), 10000) == []


def test_catch_up_fills_single_block_holes():
    """实时腿漏掉的单块洞，补块腿下一轮捡起来（自带补漏）。"""
    got = _run_catch_up(_FakeHeight([(0, 99), (101, 199), (201, 500)]), 500)
    assert got == [(100, 100), (200, 200)]


def test_catch_up_does_not_exceed_ceiling():
    """洞的右端不能越过上游共识（越界的高度上游还没数据）。"""
    got = _run_catch_up(_FakeHeight(), 250, batch=100)
    assert got == [(0, 99), (100, 199), (200, 250)]


def test_catch_up_grows_with_chain():
    """补的过程中链在涨（每轮重读上游）：补完旧洞接着补新出的块，直到追平。"""
    seq, last = iter([200, 300, 400]), [400]

    def latest():
        last[0] = next(seq, last[0])
        return last[0]

    got = _run_catch_up(_FakeHeight(), latest, batch=100)
    assert got == [(0, 99), (100, 199), (200, 299), (300, 399), (400, 400)]
    assert got == sorted(got)                 # 只往前，不回头


def test_no_livelock_when_height_not_registered():
    """极端情况：块补成功了但 `_height` 一直没登记 → 不能每轮回头补同一个洞。

    正常后端不会这样（处理过的块都会登记），但只认 `_height` 的话这种情况会原地打转。
    """
    class _NeverRegisters(_FakeHeight):
        def add(self, lo, hi):   # 写了等于没写
            pass

    got = _run_catch_up(_NeverRegisters(), 500, batch=100)
    assert got == [(0, 99), (100, 199), (200, 299), (300, 399), (400, 499), (500, 500)]
    assert len(got) == len(set(got))        # 一个区间都没重复补


def test_rescan_only_after_deadline():
    """RESCAN_S 没到就不重扫：一轮里连着补完整个洞，不会每批都去查 `_height`。"""
    height = _FakeHeight()
    got = _run_catch_up(height, 1000, rescan_s=3600, batch=100)
    assert got[0] == (0, 99) and got[-1] == (1000, 1000)
    assert len(got) == 11
    assert height.scans == 2          # 一轮补完 + 收尾确认没洞了


def _main():
    fns = [(k, v) for k, v in sorted(globals().items())
           if k.startswith("test_") and callable(v)]
    bad = 0
    for name, fn in fns:
        try:
            fn()
            print(f"  PASS  {name}")
        except AssertionError as e:
            bad += 1
            print(f"  FAIL  {name}: {e}")
        except Exception as e:  # noqa: BLE001
            bad += 1
            print(f"  ERROR {name}: {type(e).__name__}: {e}")
    print(f"\n{len(fns) - bad}/{len(fns)} passed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(_main())
