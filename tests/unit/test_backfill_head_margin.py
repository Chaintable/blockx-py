"""Backfill keeps the newest bundles out of the bundle stage (blockx/_pipeline.py).

BlockDB leaves a table's newest heights unmerged, so a whole bundle ending within
BUNDLE_HEAD_MARGIN blocks of where upstream is ready runs block by block instead.
"""

import sys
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
