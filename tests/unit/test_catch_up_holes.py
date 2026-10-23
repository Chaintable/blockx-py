"""Hole-driven catch-up, with stubs only.

Two things are checked:
  1. the to-do list `_missing_ranges` computes (bottom hole / middle hole / covered / beyond the
     ceiling / fragments ...);
  2. the height ranges `Pipeline._catch_up` actually submits -- in particular, when something else
     (a backfill) fills a large stretch of `_height` meanwhile, the next round skips it.

The stub behaves like the backend: every submitted batch is registered in `_height` and merged
with adjacent ranges (every processed block is registered, adjacent ranges merge).

"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _pipeline as P


# ---------------------------------------------------------------- _missing_ranges

def _mr(covered, lo, hi):
    return P._missing_ranges(covered, lo, hi)


def test_empty_height_table():
    """An empty `_height` (never written) -> the whole range needs filling."""
    assert _mr([], 0, 1000) == [(0, 1000)]


def test_bottom_hole_is_not_skipped():
    """The lowest range is [12518, 204440]: 0..12517 was never processed.

    Taking "the right end of the first range" answers 204440 and treats the bottom hole as done,
    so it is never filled;
    the hole-driven list has to start with [0, 12517].
    """
    assert _mr([(12518, 204440)], 0, 300000) == [(0, 12517), (204441, 300000)]


def test_first_interval_covers_origin():
    """The first range starts at 0 -> continue from its right end + 1."""
    assert _mr([(0, 500)], 0, 1000) == [(501, 1000)]


def test_middle_covered_range_is_skipped():
    """[0,30000] and [40000,50000] are done -> fill 30001..39999, skip 40000..50000, go on from 50001."""
    holes = _mr([(0, 30000), (40000, 50000)], 0, 60000)
    assert holes == [(30001, 39999), (50001, 60000)]
    assert not any(lo <= 45000 <= hi for lo, hi in holes)   # nothing covered is on the list


def test_fully_covered():
    """Covered up to the upstream consensus -> no holes -> catch-up ends, realtime starts."""
    assert _mr([(0, 1000)], 0, 1000) == []


def test_covered_beyond_ceiling():
    """Covered beyond the upstream consensus (another writer, or realtime at the head) -> what is
    above the ceiling does not count, and does not raise."""
    assert _mr([(0, 5000)], 0, 1000) == []
    assert _mr([(0, 100), (900, 5000)], 0, 1000) == [(101, 899)]


def test_many_fragments():
    """A fragmented `_height` (thousands of ranges): the holes are the gaps between them."""
    assert _mr([(0, 10), (12, 12), (15, 20), (25, 25)], 0, 30) == [
        (11, 11), (13, 14), (21, 24), (26, 30)]


def test_unsorted_overlapping_adjacent_input():
    """Unsorted / overlapping / touching input is normalised: no negative or duplicate ranges."""
    assert _mr([(50, 80), (0, 20), (10, 30), (31, 49)], 0, 100) == [(81, 100)]


def test_single_block_hole():
    """A single missing block (the kind realtime drops) -> a one-height hole."""
    assert _mr([(0, 99), (101, 200)], 0, 200) == [(100, 100)]


def test_ceiling_below_covered():
    """The upstream consensus is below what is covered (upstream just started / went back) ->
    nothing to fill, and no reversed range."""
    assert _mr([(0, 1000)], 0, 500) == []
    assert _mr([], 0, -1) == []


# ---------------------------------------------------------------- stubs

class _FakeHeight:
    """A mutable `_height`: what this run writes is registered, and "filled by someone else" can be
    scripted in.

    Args:
        initial:  the ranges present from the start.
        external: {rescan number: [(lo, hi), ...]} -- what another process (a backfill) fills meanwhile.
    """

    def __init__(self, initial=(), external=None):
        self.ivs = []
        self.external = dict(external or {})
        self.scans = 0
        for lo, hi in initial:
            self.add(lo, hi)

    def add(self, lo, hi):
        """Register [lo, hi] and merge it with adjacent / overlapping ranges (as the server does)."""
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
    """Run `_catch_up` and return the height ranges it actually submitted, [(lo, hi), ...].

    rescan_s=0 -> a rescan after every batch, which makes the rescans easy to assert on.
    """
    submitted = []
    saved = (P._covered_intervals, P._fetch_block_triples, P.run_blocks, P.BATCH, P.RESCAN_S,
             P._start_height)

    def _fake_run_blocks(triples, *_a, **_kw):
        lo, hi = triples[0]["height"], triples[-1]["height"]
        submitted.append((lo, hi))
        height.add(lo, hi)          # the backend registers every processed block in `_height`
        return (len(triples), [], 0)

    P._covered_intervals = height.scan
    P._fetch_block_triples = lambda _chain, lo, hi: [
        {"id": f"b{h}", "height": h, "timestamp": ""} for h in range(lo, hi + 1)]
    P.run_blocks = _fake_run_blocks
    P.BATCH, P.RESCAN_S = batch, rescan_s
    # `_catch_up` asks `_origin_height()` for the table's start height (a backend call). These
    # cases are all about tables starting at 0, so it is stubbed to 0.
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
    """`_height` = [12518, 204440], upstream at 205000.

    Filling starts at 0 (not at 204441) and skips 12518..204440 entirely.
    """
    got = _run_catch_up(_FakeHeight([(12518, 204440)]), 205000, batch=5000)
    assert got[:3] == [(0, 4999), (5000, 9999), (10000, 12517)]   # from 0 to the hole's right end
    assert not any(lo <= 100000 <= hi for lo, hi in got)          # nothing covered was submitted
    assert got[3:] == [(204441, 205000)]                          # then the hole above


def test_catch_up_picks_up_others_backfill():
    """This run reaches 9, a backfill takes `_height` to 10000 -> the next round goes on from 10001."""
    got = _run_catch_up(_FakeHeight(external={2: [(0, 10000)]}), 10500, batch=10)
    assert got[0] == (0, 9)                        # batch 1: empty table -> from 0
    assert got[1] == (10001, 10010)                # after the rescan, straight to 10001
    assert all(lo > 10000 for lo, _hi in got[1:])  # nothing someone else filled is repeated


def test_catch_up_skips_middle_and_continues():
    """Further: later [0,30000] and [40000,50000] turn out to be done.

    -> fill 30001..39999, skip 40000..50000, then 50001 up to upstream.
    """
    got = _run_catch_up(
        _FakeHeight([(0, 10000)], external={2: [(0, 30000), (40000, 50000)]}),
        60000, batch=10000)
    assert got[0] == (10001, 20000)                 # round 1 from 10001
    assert got[1] == (30001, 39999)                 # after the rescan, 30001 to the hole's right end
    assert got[2] == (50001, 60000)                 # 40000..50000 skipped
    assert not any(lo <= 45000 <= hi for lo, hi in got)


def test_catch_up_returns_when_no_holes():
    """No holes -> nothing is submitted, it returns (realtime next)."""
    assert _run_catch_up(_FakeHeight([(0, 10000)]), 10000) == []


def test_catch_up_fills_single_block_holes():
    """A single block realtime dropped is picked up by the next catch-up round."""
    got = _run_catch_up(_FakeHeight([(0, 99), (101, 199), (201, 500)]), 500)
    assert got == [(100, 100), (200, 200)]


def test_catch_up_does_not_exceed_ceiling():
    """A hole never extends past the upstream consensus (upstream has no data there yet)."""
    got = _run_catch_up(_FakeHeight(), 250, batch=100)
    assert got == [(0, 99), (100, 199), (200, 250)]


def test_catch_up_grows_with_chain():
    """The chain grows while filling (upstream is re-read every round): after the old holes come the
    new blocks, until level."""
    seq, last = iter([200, 300, 400]), [400]

    def latest():
        last[0] = next(seq, last[0])
        return last[0]

    got = _run_catch_up(_FakeHeight(), latest, batch=100)
    assert got == [(0, 99), (100, 199), (200, 299), (300, 399), (400, 400)]
    assert got == sorted(got)                 # forward only


def test_no_livelock_when_height_not_registered():
    """Blocks submitted but never registered in `_height` -> the same hole must not be refilled
    every round.

    A healthy backend registers every processed block, but going by `_height` alone this would spin.
    """
    class _NeverRegisters(_FakeHeight):
        def add(self, lo, hi):   # writing registers nothing
            pass

    got = _run_catch_up(_NeverRegisters(), 500, batch=100)
    assert got == [(0, 99), (100, 199), (200, 299), (300, 399), (400, 499), (500, 500)]
    assert len(got) == len(set(got))        # no range was filled twice


def test_rescan_only_after_deadline():
    """No rescan before RESCAN_S: one round fills the whole hole without reading `_height` per batch."""
    height = _FakeHeight()
    got = _run_catch_up(height, 1000, rescan_s=3600, batch=100)
    assert got[0] == (0, 99) and got[-1] == (1000, 1000)
    assert len(got) == 11
    assert height.scans == 2          # one round + the final "no holes left" check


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
