"""Backfill keeps the newest bundles out of the bundle stage (blockx/_pipeline.py).

BlockDB leaves a table's newest heights unmerged, so a whole bundle ending within
BUNDLE_HEAD_MARGIN blocks of where upstream is ready runs block by block instead. Likewise a
whole bundle whose last block is younger than BUNDLE_HEAD_EXPORT_S: its lake file is not exported
yet, so its bundle task would fail with "bundle file not found".
"""

import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _pipeline as P

split = P._split_for_backfill


def test_margin_is_ten_blocks():
    assert P.BUNDLE_HEAD_MARGIN == 10


def test_bundle_ending_close_to_ready_runs_as_blocks():
    # 6,000 is 5 short of 6,005: the last bundle joins the tail leftover
    assert split(1, 6005, 6005, 0) == ((1, 5), [(5001, 6005)])


def test_bundle_ending_far_enough_from_ready_stays_a_bundle():
    assert split(1, 6100, 6100, 0) == ((1, 6), [(6001, 6100)])


def test_bundle_ending_exactly_at_the_margin_stays_a_bundle():
    assert split(1, 6010, 6010, 0) == ((1, 6), [(6001, 6010)])


def test_bundle_ending_on_ready_runs_as_blocks():
    assert split(1, 6000, 6000, 0) == ((1, 5), [(5001, 6000)])


def test_only_ready_counts_not_the_end():
    # an end well below where upstream is ready keeps every whole bundle
    assert split(1, 6005, 9000, 0) == ((1, 6), [(6001, 6005)])


def test_no_whole_bundle_left_merges_with_the_head_leftover():
    assert split(4500, 6005, 6005, 0) == (None, [(4500, 6005)])


def test_every_whole_bundle_moved_without_a_head_leftover():
    assert split(5001, 6005, 6005, 0) == (None, [(5001, 6005)])


def test_head_leftover_is_kept_when_bundles_remain():
    assert split(1500, 6005, 6005, 0) == ((3, 5), [(1500, 2000), (5001, 6005)])


def test_bundle_below_the_online_start_stays_a_bundle():
    # a block task below the online start height is refused, so the margin cannot apply there
    assert split(1, 3000, 3005, 5001) == ((1, 3), [])


def test_range_without_a_whole_bundle_is_unchanged():
    assert split(5500, 5600, 5600, 0) == (None, [(5500, 5600)])


def test_export_margin_is_fifteen_minutes():
    assert P.BUNDLE_HEAD_EXPORT_S == 15 * 60


def _ages(**by_height):
    """age_s for split: the given heights have these ages, every other height is old."""
    return lambda h: by_height.get(f"h{h}", 3600.0)


def test_bundle_filled_too_recently_runs_as_blocks():
    # 6,000 is 100 blocks below ready (clear of the block margin) but only 5 minutes old
    assert split(1, 6100, 6100, 0, age_s=_ages(h6000=300.0)) == ((1, 5), [(5001, 6100)])


def test_several_recent_bundles_all_move():
    ages = _ages(h6000=60.0, h5000=500.0)
    assert split(1, 6100, 6100, 0, age_s=ages) == ((1, 4), [(4001, 6100)])


def test_bundle_old_enough_stays_a_bundle():
    assert split(1, 6100, 6100, 0, age_s=_ages(h6000=P.BUNDLE_HEAD_EXPORT_S)) == ((1, 6), [(6001, 6100)])


def test_unknown_age_keeps_the_bundle():
    # no chain.block row / unreadable timestamp: behave as before rather than guess
    assert split(1, 6100, 6100, 0, age_s=lambda h: None) == ((1, 6), [(6001, 6100)])


def test_recent_bundle_below_the_online_start_stays_a_bundle():
    assert split(1, 6100, 6100, 6001, age_s=_ages(h6000=60.0)) == ((1, 6), [(6001, 6100)])


def test_age_is_only_read_where_the_block_margin_does_not_already_decide():
    asked = []

    def age_s(h):
        asked.append(h)
        return 3600.0

    # 6,000 is within the block margin of 6,005, so only 5,000 needs its age
    assert split(1, 6005, 6005, 0, age_s=age_s) == ((1, 5), [(5001, 6005)])
    assert asked == [5000]


def test_age_stops_at_the_first_old_bundle():
    asked = []

    def age_s(h):
        asked.append(h)
        return 60.0 if h == 6000 else 3600.0

    split(1, 6100, 6100, 0, age_s=age_s)
    assert asked == [6000, 5000]


@pytest.fixture
def ran(monkeypatch):
    """A backfill whose upstream is ready up to 6,005; records what was submitted."""
    ran = []

    def bundles(first, last, *a, **k):
        ran.append(("bundle", first, last))

    def run_blocks(triples, *a, **k):
        ran.append(("block", triples[0]["height"], triples[-1]["height"]))
        return len(triples), [], 0

    monkeypatch.setattr(P, "backfill_block_bundles", bundles)
    monkeypatch.setattr(P, "run_blocks", run_blocks)
    monkeypatch.setattr(P, "_fetch_block_triples",
                        lambda chain, lo, hi, **k: [{"height": h} for h in range(lo, hi + 1)])
    monkeypatch.setattr(P, "_upstream_heights", lambda names: {n: 6005 for n in names})
    monkeypatch.setattr(P, "_assert_table_exists", lambda *a: None)
    monkeypatch.setattr(P, "_target_kind", lambda t: "block")
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "eth")
    return ran


def _timestamped(ages):
    """A `_fetch_block_triples` whose blocks carry a timestamp `ages[height]` seconds old
    (default: an hour)."""
    def fetch(chain, lo, hi, **k):
        now = time.time()
        return [{"height": h, "id": f"0x{h:x}",
                 "timestamp": datetime.fromtimestamp(now - ages.get(h, 3600.0),
                                                     timezone.utc).isoformat()}
                for h in range(lo, hi + 1)]
    return fetch


def _pipe():
    return P.Pipeline(sources=[{"table_id": "chain.trace.eth", "func_id": "f"}],
                      target="chaintabledev.out")


def test_backfill_to_the_latest_runs_the_newest_bundle_block_by_block(ran, capsys):
    _pipe().backfill(1)
    blocks = [r for r in ran if r[0] == "block"]
    assert ran[0] == ("bundle", 1, 5)
    assert (blocks[0][1], blocks[-1][2]) == (5001, 6005)
    assert "within 10 blocks of where upstream is ready" in capsys.readouterr().out


def test_backfill_ending_lower_is_not_affected(ran, capsys):
    _pipe().backfill(1, 5000)
    assert ran == [("bundle", 1, 5)]
    assert "within 10 blocks" not in capsys.readouterr().out


def test_backfill_runs_a_bundle_without_a_lake_file_yet_block_by_block(ran, monkeypatch, capsys):
    # upstream ready up to 6,005; the bundle 4,001-5,000 filled 5 minutes ago
    monkeypatch.setattr(P, "_fetch_block_triples", _timestamped({5000: 300.0}))
    _pipe().backfill(1)
    blocks = [r for r in ran if r[0] == "block"]
    assert ran[0] == ("bundle", 1, 4)
    assert (blocks[0][1], blocks[-1][2]) == (4001, 6005)
    assert "filled less than 15 minutes ago" in capsys.readouterr().out


def test_backfill_keeps_old_bundles_as_bundles(ran, monkeypatch):
    monkeypatch.setattr(P, "_fetch_block_triples", _timestamped({}))
    _pipe().backfill(1)
    assert ran[0] == ("bundle", 1, 5)


def test_a_failed_age_read_keeps_the_bundle(ran, monkeypatch):
    # the age read is best effort: it raising (or the account being throttled) must not stop a
    # backfill that ran as bundles before, and it never waits a throttle out
    asked = []

    def fetch(chain, lo, hi, **k):
        if lo == hi == 5000:          # the age read of the bundle 4,001-5,000
            asked.append(k)
            raise RuntimeError("UNAVAILABLE: proxy unavailable")
        return [{"height": h} for h in range(lo, hi + 1)]

    monkeypatch.setattr(P, "_fetch_block_triples", fetch)
    _pipe().backfill(1)
    assert ran[0] == ("bundle", 1, 5)
    assert asked == [{"wait_out_throttle": False}]


def test_a_bundle_moved_to_blocks_reports_call_failed_instead_of_aborting(ran, monkeypatch, capsys):
    # upstream ready up to 6,100, only the bundle 5,001-6,000 asked for, filled 5 minutes ago: it
    # now runs block by block, and its first block raising in the function must not stop the
    # other 999 -- as a bundle, the failure was collected and reported
    from blockx import _block_backfill as bb

    submitted = []

    class Task:
        def __init__(self, height):
            self.height = height

        async def submit_async(self, timeout=None, gate=None):
            submitted.append(self.height)
            ok = self.height != 5001
            return type("R", (), {
                "task_result": type("TR", (), {"success": ok,
                                               "failure_code": "" if ok else "CALL_FAILED"})(),
                "handler_result": {"written_rows": 1} if ok else None})()

    async def no_sleep(s):
        pass

    monkeypatch.setattr(P, "run_blocks", bb.run_blocks)
    monkeypatch.setattr(bb, "_build_task", lambda t, *a: Task(t["height"]))
    monkeypatch.setattr(bb.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(P, "RETRY_WAIT_S", 0)
    monkeypatch.setattr(P, "_upstream_heights", lambda names: {n: 6100 for n in names})
    monkeypatch.setattr(P, "_fetch_block_triples", _timestamped({6000: 300.0}))

    result = _pipe().backfill(5001, 6000)

    assert not any(r[0] == "bundle" for r in ran)
    assert set(submitted) == set(range(5001, 6001))
    assert result.tail_done == 999
    assert [h for h, _c, _m in result.tail_failures] == [5001]
    assert "the first block (5,001) failed with CALL_FAILED" in capsys.readouterr().out
