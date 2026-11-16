"""Backfill below the sources' online start height (blockx/_pipeline.py).

BlockDB keeps only about a week of a chain's trace and event rows readable one block at a time;
older blocks are read a whole bundle at a time and a per-block read is refused. A backfill range
that starts or ends mid-bundle down there leaves leftover blocks that can never succeed, so it is
refused before anything is submitted, naming the range to use instead.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _pipeline as P
from conftest import REAL_ONLINE_START_HEIGHT

ONLINE_START = 5001          # a bundle's first block, as the server always sets it


@pytest.fixture
def pipe(monkeypatch):
    """A pipeline whose trace source has an online start height; `ran` records what was submitted
    as (kind, lo, hi)."""
    ran = []
    online = {"chain.trace.eth": ONLINE_START}

    def bundles(first, last, *a, **k):
        ran.append(("bundle", first, last))

    def run_blocks(triples, *a, **k):
        ran.append(("block", triples[0]["height"], triples[-1]["height"]))
        return len(triples), [], 0

    def meta(name, **k):
        return {"id": name, "online_start_height": online.get(name, 0)}

    monkeypatch.setattr(P, "_online_start_height", REAL_ONLINE_START_HEIGHT)
    monkeypatch.setattr(P, "_block_table_meta", meta)
    monkeypatch.setattr(P, "backfill_block_bundles", bundles)
    monkeypatch.setattr(P, "run_blocks", run_blocks)
    monkeypatch.setattr(P, "_fetch_block_triples",
                        lambda chain, lo, hi, **k: [{"height": h} for h in range(lo, hi + 1)])
    monkeypatch.setattr(P, "_upstream_heights", lambda names: {n: 10_000 for n in names})
    monkeypatch.setattr(P, "_assert_table_exists", lambda *a: None)
    monkeypatch.setattr(P, "_target_kind", lambda t: "block")
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "eth")
    pipe = P.Pipeline(sources=[{"table_id": "chain.trace.eth", "func_id": "f"}],
                      target="chaintabledev.out", requires=["chaintabledev.dep"])
    return pipe, ran, online


def _refused(pipe, start, end):
    p, ran, _ = pipe
    with pytest.raises(ValueError) as e:
        p.backfill(start, end)
    assert ran == [], "nothing may be submitted once the range is refused"
    return str(e.value)


def test_end_mid_bundle_below_online_start_is_refused(pipe):
    msg = _refused(pipe, 1, 1001)
    assert "pipe.backfill(1, 2000)" in msg
    assert "chain.trace.eth" in msg and "5,001" in msg


def test_start_mid_bundle_below_online_start_is_refused(pipe):
    assert "pipe.backfill(1001, 3000)" in _refused(pipe, 1500, 3000)


def test_both_ends_are_aligned_in_the_suggestion(pipe):
    assert "pipe.backfill(1001, 4000)" in _refused(pipe, 1500, 3500)


def test_range_inside_one_old_bundle_is_refused(pipe):
    assert "pipe.backfill(1001, 2000)" in _refused(pipe, 1200, 1300)


def test_only_the_end_below_online_start_has_to_move(pipe):
    # the end is in the online window, so it stays; only the start is widened
    assert "pipe.backfill(4001, 5500)" in _refused(pipe, 4500, 5500)


def test_whole_bundles_below_online_start_run(pipe):
    p, ran, _ = pipe
    p.backfill(1, 2000)
    assert ran == [("bundle", 1, 2)]


def test_leftovers_inside_the_online_window_still_run_as_blocks(pipe):
    p, ran, _ = pipe
    p.backfill(4001, 6500)
    blocks = [r for r in ran if r[0] == "block"]      # split into batches, however many
    assert ran[0] == ("bundle", 5, 6)
    assert (blocks[0][1], blocks[-1][2]) == (6001, 6500)


def test_start_exactly_at_online_start_may_end_anywhere(pipe):
    p, ran, _ = pipe
    p.backfill(5001, 5010)
    assert ran == [("block", 5001, 5010)]


def test_height_zero_is_a_bundle_of_its_own(pipe):
    p, ran, _ = pipe
    p.backfill(0, 1000)
    assert ran == [("bundle", 0, 1)]


def test_required_table_counts_too(pipe):
    p, ran, online = pipe
    online["chain.trace.eth"] = 0
    online["chaintabledev.dep"] = ONLINE_START
    assert "chaintabledev.dep" in _refused(pipe, 1, 1001)


def test_no_online_start_means_no_limit(pipe):
    p, ran, online = pipe
    online.clear()
    p.backfill(1, 1001)
    assert ran == [("bundle", 1, 1), ("block", 1001, 1001)]


def test_older_blockdb_py_without_the_field_means_no_limit(pipe, monkeypatch):
    p, ran, _ = pipe
    monkeypatch.setattr(P, "_block_table_meta", lambda name, **k: {"id": name, "start_height": 0})
    p.backfill(1, 1001)
    assert ran == [("bundle", 1, 1), ("block", 1001, 1001)]


def test_start_clamped_to_a_mid_bundle_start_height_moves_forward_not_back(pipe, monkeypatch):
    # widening to 1001 would be clamped straight back to 1500, so the next bundle is named
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 1500)
    assert "pipe.backfill(2001, 4000)" in _refused(pipe, 0, 4000)


def test_nothing_left_once_aligned_says_so(pipe, monkeypatch):
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 1500)
    msg = _refused(pipe, 1500, 1900)
    assert "pipe.backfill(" not in msg and "at least one whole bundle" in msg
