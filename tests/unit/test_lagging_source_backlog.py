"""一个 source 远远落后时 update 的行为（address_used_chain.arb, 2026-10：token_transfer.arb 落后 5 亿块，
对齐器囤到 OOM、期间一个任务没提交也没任何提示）。

blockdb-py 那边给囤积加了上限、超出的高度记成区间交出来；这里钉住 Pipeline 这边：
  - 超上限后内存不再增长，且 stderr 上有警告（谁落后、落后多少、丢了什么、该怎么办），10 分钟重复一次
  - 追上后被丢的区间批量补齐（L1 目标从区间补，块表目标由补洞从 _height 找）
  - bundle 回填场景（追上了但不发事件）由补洞对账兜底
  - 启动时上游差距大就先说

不连后端，全靠桩。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pytest

from blockx import _pipeline as P

blockdb_align = pytest.importorskip("blockdb._block_table._align")
from blockdb import WorldStateReadyEvent  # noqa: E402
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED  # noqa: E402

TX = "chain.tx.arb"
CON = "contract.contract.arb"
TOKEN = "token.token_transfer.arb"
TARGET = "address.address_used_chain.arb"


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def blk(h):
    return WorldStateReadyEvent(block_id=f"0x{h:x}", block_height=h, block_timestamp="2026-10-14T00:00:00Z")


def push(aligner, table, heights):
    for h in heights:
        for _ in aligner.feed(table, blk(h), KIND_COMMITTED):
            pass


TOPS = {TX: 514_619_697, CON: 514_619_698, TOKEN: 4_739_847}   # 各表 _height 的最高高度（10-14 实测）


@pytest.fixture
def consensus(monkeypatch):
    heights = {TX: 514_619_696, CON: 514_619_697, TOKEN: 3_941_120}
    monkeypatch.setattr(P, "_upstream_heights", lambda names, wait_out_throttle=True:
                        {n: heights[n] for n in names})
    monkeypatch.setattr(P, "_consensus_height", lambda name, wait_out_throttle=True: heights[name])
    monkeypatch.setattr(P, "_covered_intervals", lambda name, wait_out_throttle=True:
                        [(0, heights[name]), (heights[name] + 2, TOPS[name])])
    monkeypatch.setattr(blockdb_align, "_query_consensus_height", lambda name: 0)
    return heights


class RecordingRepair:
    def __init__(self):
        self.added = []

    def add(self, ranges):
        self.added.extend(ranges)


# ---------------------------------------------------------------- 超上限：内存不涨 + 警告

def test_over_the_cap_memory_stops_growing_and_stderr_says_who_lags(consensus, capsys):
    a = blockdb_align.Aligner([TX, CON, TOKEN], [], held_max=1000)
    clock = Clock()
    repair = RecordingRepair()
    watch = P._BacklogWatch(TARGET, [TX, CON, TOKEN], (), repair, has_height=False, clock=clock)

    held = []
    for start in range(514_600_000, 514_620_000, 2000):
        push(a, TX, range(start, start + 2000))
        push(a, CON, range(start, start + 2000))
        held.append(a.backlog()["held"])
        clock.t += P.BACKLOG_CHECK_S
        watch.check(a)
    assert max(held) <= 1000 and held[-1] == held[0], "囤积量到上限后就不再增长"

    err = capsys.readouterr().err
    assert err.count("⚠") == 1, "首次丢弃立刻警告一次，10 分钟内不重复"
    # tx/contract 按订阅里见到的最新块，token_transfer 一个事件没来、按它 _height 的最高高度
    assert f"{TOKEN} is {514_601_999 - 4_739_847:,} blocks behind" in err, "警告时 tx 见到的最新块"
    assert f"backfill {TOKEN} first" in err
    assert "pipe.backfill(start=514600333, end=514601999)" in err, "警告打的是当时已知的区间"
    assert P._merge_ranges(repair.added) == [(514_600_333, 514_619_999)], "区间交给了 L1 的补块"


def test_warning_repeats_every_ten_minutes_and_says_when_it_is_over(consensus, capsys):
    a = blockdb_align.Aligner([TX, TOKEN], [], held_max=10)
    clock = Clock()
    watch = P._BacklogWatch(TARGET, [TX, TOKEN], clock=clock)
    h = 1
    for _ in range(3):
        push(a, TX, range(h, h + 100))
        h += 100
        watch.check(a)
        clock.t += P.BACKLOG_WARN_S
    assert capsys.readouterr().err.count("⚠") == 3
    assert watch.lagging
    watch.check(a)                     # 一整个间隔没有再丢 -> 结束
    out = capsys.readouterr()
    assert not watch.lagging
    assert "level again" in out.out and "⚠" not in out.err


def test_skipped_heights_are_a_plain_line_not_a_warning(consensus, capsys):
    """偶尔丢一条事件（at-most-once）不是「落后」，不该红字。"""
    clock = Clock()
    a = blockdb_align.Aligner([TX, TOKEN], [], clock=clock)
    for h in range(100, 111):
        push(a, TX, [h])
        if h != 105:
            push(a, TOKEN, [h])
    clock.t += blockdb_align.HOPELESS_GRACE_S + blockdb_align.SWEEP_S
    push(a, TX, [111])
    watch = P._BacklogWatch(TARGET, [TX, TOKEN], clock=clock)
    watch.check(a)
    out = capsys.readouterr()
    assert out.err == ""
    assert "1 height(s) a source skipped" in out.out
    assert not watch.lagging


def test_old_blockdb_without_backlog_is_left_alone():
    watch = P._BacklogWatch(TARGET, [TX, TOKEN])
    watch.check(object())              # 没有 backlog()：什么也不做、不报错


# ---------------------------------------------------------------- 追上后批量补齐（L1：从区间补）

class Pacer:
    interval_s = 0.25

    @staticmethod
    def rate_for(age):
        return 8.0


def triples(lo, hi):
    return [{"id": f"0x{h:x}", "height": h, "timestamp": "2026-10-14T00:00:00Z"} for h in range(lo, hi + 1)]


def test_l1_dropped_ranges_filled_once_the_lagging_source_catches_up(consensus, monkeypatch):
    monkeypatch.setattr(P, "_fetch_block_triples", lambda chain, lo, hi, wait_out_throttle=True:
                        triples(lo, hi))
    repair = P._DroppedRepair(TARGET, "arb", 0, [TX, CON, TOKEN])
    repair.add([(514_600_500, 514_600_999)])

    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    assert repair.next_triple() is None, "落后的 source 还没追上：一个都不补"

    consensus[TOKEN] = 514_619_000          # 追上了
    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    done = []
    while (t := repair.next_triple()) is not None:
        repair.on_result(t["height"], True, "", "")
        done.append(t["height"])
    assert done == list(range(514_600_500, 514_601_000)), "整段一次排进来、从低到高"
    assert repair.pending() == []


def test_l1_failed_height_stays_pending_until_it_goes_through(consensus, monkeypatch):
    monkeypatch.setattr(P, "_fetch_block_triples", lambda chain, lo, hi, wait_out_throttle=True:
                        triples(lo, hi))
    consensus[TOKEN] = consensus[TX]
    repair = P._DroppedRepair(TARGET, "arb", 0, [TX, TOKEN])
    repair.add([(100, 102)])
    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    for h, ok in ((100, True), (101, False), (102, True)):
        assert repair.next_triple()["height"] == h
        repair.on_result(h, ok, "CALL_FAILED", "boom")
    assert repair.pending() == [(101, 101)], "失败的不丢，下次扫描再来"


def test_l1_repair_reads_nothing_while_nothing_was_dropped(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("没有被丢的区间时不该查共识 / _height")
    monkeypatch.setattr(P, "_upstream_heights", boom)
    repair = P._DroppedRepair(TARGET, "arb", 0, [TX, TOKEN])
    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    assert repair.next_triple() is None


def test_l1_ranges_below_origin_or_above_ready_are_not_queued(consensus):
    consensus[TOKEN] = 1_000
    repair = P._DroppedRepair(TARGET, "arb", 500, [TX, TOKEN])
    repair.add([(100, 600), (900, 2_000)])
    assert repair._find_holes(1_000) == [(500, 600), (900, 1_000)]


# ---------------------------------------------------------------- 块表目标：补洞对账兜底（含 bundle 回填）

def test_block_target_repair_finds_dropped_heights_in_height_after_a_bundle_catch_up(consensus, monkeypatch):
    """落后的 source 是用 bundle 回填追上的（不发订阅事件），被丢的高度一个通知都不会再来；
    补洞拿目标 _height 对比上游共识最小值，照样找得出来。"""
    covered = [(0, 514_600_499)]             # 目标在被丢的区间之前都处理过
    monkeypatch.setattr(P, "_covered_intervals", lambda name, wait_out_throttle=True: covered)
    repair = P._HoleRepair("token.x.arb", "arb", 0, [TX, CON, TOKEN])

    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    assert repair._ranges == [], "还没追上：最小共识在 token_transfer 那里，没有洞可补"

    consensus[TOKEN] = 514_619_697           # bundle 回填追上（不发事件）
    repair.scan(514_620_000, Pacer.interval_s, Pacer.rate_for)
    settle = int(P.REPAIR_SETTLE_S / Pacer.interval_s)
    assert repair._ranges == [(514_600_500, 514_619_696 - settle)]


# ---------------------------------------------------------------- 启动自检

def test_startup_warns_when_upstreams_are_far_apart(consensus, capsys):
    pipe = P.Pipeline(sources=[{"table_id": t, "func_id": "address.f"} for t in (TX, CON, TOKEN)],
                      target=TARGET)
    pipe._warn_if_upstream_diverges(Pacer())
    err = capsys.readouterr().err
    assert f"⚠ {TOKEN} is {514_619_698 - 4_739_847:,} blocks" in err and "Backfill" in err


def test_startup_is_quiet_when_upstreams_are_close(consensus, capsys):
    consensus[TOKEN] = consensus[TX] - 10
    pipe = P.Pipeline(sources=[{"table_id": t, "func_id": "address.f"} for t in (TX, TOKEN)],
                      target=TARGET)
    pipe._warn_if_upstream_diverges(Pacer())
    assert capsys.readouterr().err == ""


def test_startup_ignores_a_source_whose_consensus_an_old_hole_pins(consensus, capsys):
    """chain.trace.eth 09-11 那种：漏了几个块、共识钉在洞前，但表本身在实时出块。
    source 是按事件对齐的，它没拖住任何高度，不该报「落后」。"""
    consensus[TOKEN] = 1_000                 # 共识被老洞钉住
    TOPS_BACKUP = dict(TOPS)
    TOPS[TOKEN] = TOPS[TX]                   # 实际写到了链头
    try:
        pipe = P.Pipeline(sources=[{"table_id": t, "func_id": "address.f"} for t in (TX, TOKEN)],
                          target=TARGET)
        pipe._warn_if_upstream_diverges(Pacer())
        assert capsys.readouterr().err == ""
    finally:
        TOPS.update(TOPS_BACKUP)


def test_a_lagging_requires_table_is_named_by_its_consensus(consensus, capsys):
    """依赖表（requires）拖住高度靠的就是共识（Check B），所以它按共识算。"""
    consensus[TOKEN] = 1_000
    pipe = P.Pipeline(sources=[{"table_id": TX, "func_id": "address.f"}], requires=[TOKEN],
                      target=TARGET)
    pipe._warn_if_upstream_diverges(Pacer())
    assert f"⚠ {TOKEN} is {514_619_697 - 1_000:,} blocks" in capsys.readouterr().err

