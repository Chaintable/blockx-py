"""What update does when one source is far behind the others (with token_transfer.arb half a
billion blocks behind, the aligner used to hold events until the process ran out of memory,
submitting nothing and saying nothing).

blockdb-py caps what it holds and hands the heights past the cap over as ranges. Pinned here,
Pipeline's side:
  - past the cap memory stops growing, and stderr says who is behind, by how much, what was
    dropped and what to do -- repeated every 10 minutes
  - once caught up, the dropped ranges are filled (an L1 target from the ranges, a block target
    by hole repair from `_height`)
  - catching up through a bundle backfill (which emits no events) is covered by hole repair
  - a large gap between the upstreams is reported at start

Stubs only, no backend.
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


TOPS = {TX: 514_619_697, CON: 514_619_698, TOKEN: 4_739_847}   # highest height in each `_height`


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


# ---------------------------------------------------------------- past the cap: no growth + a warning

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
    assert max(held) <= 1000 and held[-1] == held[0], "what is held stops growing at the cap"

    err = capsys.readouterr().err
    assert err.count("⚠") == 1, "the first drop warns at once, not again within 10 minutes"
    # tx/contract by the newest block seen on the subscription; token_transfer, with no event yet,
    # by the highest height in its `_height`
    assert f"{TOKEN} is {514_601_999 - 4_739_847:,} blocks behind" in err, "measured against the newest tx block seen"
    assert f"backfill {TOKEN} first" in err
    assert "pipe.backfill(start=514600333, end=514601999)" in err, "the warning names the range known then"
    assert P._merge_ranges(repair.added) == [(514_600_333, 514_619_999)], "the ranges went to the L1 repair"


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
    watch.check(a)                     # a whole interval without a drop -> over
    out = capsys.readouterr()
    assert not watch.lagging
    assert "level again" in out.out and "⚠" not in out.err


def test_skipped_heights_are_a_plain_line_not_a_warning(consensus, capsys):
    """An occasional lost event (at-most-once delivery) is not "behind" and gets no red line."""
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
    watch.check(object())              # no backlog(): does nothing, raises nothing


# ---------------------------------------------------------------- filled once caught up (L1: from the ranges)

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
    assert repair.next_triple() is None, "the lagging source has not caught up: nothing is filled"

    consensus[TOKEN] = 514_619_000          # caught up
    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    done = []
    while (t := repair.next_triple()) is not None:
        repair.on_result(t["height"], True, "", "")
        done.append(t["height"])
    assert done == list(range(514_600_500, 514_601_000)), "the whole range is queued, lowest first"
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
    assert repair.pending() == [(101, 101)], "a failed height is kept for the next scan"


def test_l1_repair_reads_nothing_while_nothing_was_dropped(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("with nothing dropped, consensus / _height must not be read")
    monkeypatch.setattr(P, "_upstream_heights", boom)
    repair = P._DroppedRepair(TARGET, "arb", 0, [TX, TOKEN])
    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    assert repair.next_triple() is None


def test_l1_ranges_below_origin_or_above_ready_are_not_queued(consensus):
    consensus[TOKEN] = 1_000
    repair = P._DroppedRepair(TARGET, "arb", 500, [TX, TOKEN])
    repair.add([(100, 600), (900, 2_000)])
    assert repair._find_holes(1_000) == [(500, 600), (900, 1_000)]


# ---------------------------------------------------------------- block target: hole repair covers it (bundle backfill too)

def test_block_target_repair_finds_dropped_heights_in_height_after_a_bundle_catch_up(consensus, monkeypatch):
    """The lagging source caught up through a bundle backfill (no subscription events), so no
    notice of the dropped heights ever comes; hole repair still finds them by comparing the
    target's `_height` with the lowest upstream consensus."""
    covered = [(0, 514_600_499)]             # the target processed everything before the dropped range
    monkeypatch.setattr(P, "_covered_intervals", lambda name, wait_out_throttle=True: covered)
    repair = P._HoleRepair("token.x.arb", "arb", 0, [TX, CON, TOKEN])

    repair.scan(None, Pacer.interval_s, Pacer.rate_for)
    assert repair._ranges == [], "not caught up: the lowest consensus is token_transfer's, no hole yet"

    consensus[TOKEN] = 514_619_697           # caught up by a bundle backfill (no events)
    repair.scan(514_620_000, Pacer.interval_s, Pacer.rate_for)
    settle = int(P.REPAIR_SETTLE_S / Pacer.interval_s)
    assert repair._ranges == [(514_600_500, 514_619_696 - settle)]


# ---------------------------------------------------------------- the start-up check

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
    """A table that missed a few blocks has its consensus pinned below the hole while it keeps
    writing new blocks. A source aligns on events, so it holds nothing back: not "behind"."""
    consensus[TOKEN] = 1_000                 # consensus pinned by an old hole
    TOPS_BACKUP = dict(TOPS)
    TOPS[TOKEN] = TOPS[TX]                   # but actually written up to the head
    try:
        pipe = P.Pipeline(sources=[{"table_id": t, "func_id": "address.f"} for t in (TX, TOKEN)],
                          target=TARGET)
        pipe._warn_if_upstream_diverges(Pacer())
        assert capsys.readouterr().err == ""
    finally:
        TOPS.update(TOPS_BACKUP)


def test_a_lagging_requires_table_is_named_by_its_consensus(consensus, capsys):
    """A requires table holds heights back through its consensus (Check B), so it is judged by it."""
    consensus[TOKEN] = 1_000
    pipe = P.Pipeline(sources=[{"table_id": TX, "func_id": "address.f"}], requires=[TOKEN],
                      target=TARGET)
    pipe._warn_if_upstream_diverges(Pacer())
    assert f"⚠ {TOKEN} is {514_619_697 - 1_000:,} blocks" in capsys.readouterr().err

