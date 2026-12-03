"""Backfill below the chain's online start height (blockx/_pipeline.py).

BlockDB keeps only about a week of a chain's trace and event rows readable one block at a time;
older blocks are read a whole bundle at a time and a per-block read is refused. A backfill range
that starts or ends mid-bundle down there is widened to the bundle's edges and the widened range
is printed, so the user does not have to know about bundles.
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
    """A pipeline on chain eth whose trace table has an online start height; `ran` records what
    was submitted as (kind, lo, hi)."""
    ran = []
    online = {"chain.trace.eth": ONLINE_START}
    ready = {"height": 10_000}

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
    monkeypatch.setattr(P, "_upstream_heights", lambda names: {n: ready["height"] for n in names})
    monkeypatch.setattr(P, "_assert_table_exists", lambda *a: None)
    monkeypatch.setattr(P, "_target_kind", lambda t: "block")
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "eth")
    pipe = P.Pipeline(sources=[{"table_id": "chain.trace.eth", "func_id": "f"}],
                      target="chaintabledev.out", requires=["chaintabledev.dep"])
    return pipe, ran, online, ready


def _refused(pipe, start, end=None):
    p, ran, _, _ = pipe
    with pytest.raises(ValueError) as e:
        p.backfill(start, end)
    assert ran == [], "nothing may be submitted once the range is refused"
    return str(e.value)


# ---------------------------------------------------------------- widened to whole bundles

def test_end_mid_bundle_below_online_start_is_widened(pipe, capsys):
    p, ran, _, _ = pipe
    p.backfill(1, 1001)
    assert ran == [("bundle", 1, 2)]
    out = capsys.readouterr().out
    assert "range widened from [1, 1,001] to [1, 2,000] (+999 blocks)" in out
    assert "5,001 of chain.trace.eth" in out


def test_start_mid_bundle_below_online_start_is_widened(pipe, capsys):
    p, ran, _, _ = pipe
    p.backfill(1500, 3000)
    assert ran == [("bundle", 2, 3)]
    assert "to [1,001, 3,000] (+499 blocks)" in capsys.readouterr().out


def test_both_ends_are_widened(pipe):
    p, ran, _, _ = pipe
    p.backfill(1500, 3500)
    assert ran == [("bundle", 2, 4)]


def test_range_inside_one_old_bundle_runs_that_bundle(pipe):
    p, ran, _, _ = pipe
    p.backfill(1200, 1300)
    assert ran == [("bundle", 2, 2)]


def test_only_the_end_below_online_start_moves(pipe):
    # the end is in the online window, so it stays; only the start is widened
    p, ran, _, _ = pipe
    p.backfill(4500, 5500)
    blocks = [r for r in ran if r[0] == "block"]
    assert ran[0] == ("bundle", 5, 5)
    assert (blocks[0][1], blocks[-1][2]) == (5001, 5500)


def test_aligned_range_is_not_announced(pipe, capsys):
    p, ran, _, _ = pipe
    p.backfill(1, 2000)
    assert ran == [("bundle", 1, 2)]
    assert "widened" not in capsys.readouterr().out


def test_leftovers_inside_the_online_window_still_run_as_blocks(pipe):
    p, ran, _, _ = pipe
    p.backfill(4001, 6500)
    blocks = [r for r in ran if r[0] == "block"]      # split into batches, however many
    assert ran[0] == ("bundle", 5, 6)
    assert (blocks[0][1], blocks[-1][2]) == (6001, 6500)


def test_start_exactly_at_online_start_may_end_anywhere(pipe):
    p, ran, _, _ = pipe
    p.backfill(5001, 5010)
    assert ran == [("block", 5001, 5010)]


def test_height_zero_is_a_bundle_of_its_own(pipe):
    p, ran, _, _ = pipe
    p.backfill(0, 1000)
    assert ran == [("bundle", 0, 1)]


def test_no_online_start_means_no_limit(pipe):
    p, ran, online, _ = pipe
    online.clear()
    p.backfill(1, 1001)
    assert ran == [("bundle", 1, 1), ("block", 1001, 1001)]


def test_older_blockdb_py_without_the_field_means_no_limit(pipe, monkeypatch):
    p, ran, _, _ = pipe
    monkeypatch.setattr(P, "_block_table_meta", lambda name, **k: {"id": name, "start_height": 0})
    p.backfill(1, 1001)
    assert ran == [("bundle", 1, 1), ("block", 1001, 1001)]


# ---------------------------------------------------------------- the line belongs to the chain

def test_the_chains_line_counts_when_every_upstream_is_a_user_table(pipe, monkeypatch, capsys):
    # user tables report no online start height of their own; the chain's trace table does
    _, ran, _, _ = pipe
    p = P.Pipeline(sources=[{"table_id": "chaintabledev.src", "func_id": "f"}],
                   target="chaintabledev.out")
    p.backfill(1, 1001)
    assert ran == [("bundle", 1, 2)]
    assert "5,001 of chain.trace.eth" in capsys.readouterr().out


def test_an_upstream_tables_own_line_does_not_count(pipe):
    p, ran, online, _ = pipe
    online.clear()
    online["chaintabledev.dep"] = ONLINE_START       # not the chain's trace table
    p.backfill(1, 1001)
    assert ran == [("bundle", 1, 1), ("block", 1001, 1001)]


# ---------------------------------------------------------------- what cannot simply widen

def test_mid_bundle_start_height_runs_the_bundle_holding_it(pipe, monkeypatch, capsys):
    # BlockDB accepts a bundle write reaching across the start height, so the bundle holding
    # 1500 runs whole instead of leaving 1500..2000 out
    p, ran, _, _ = pipe
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 1500)
    p.backfill(0, 4000)
    assert ran == [("bundle", 2, 4)]
    out = capsys.readouterr().out
    assert "to [1,001, 4,000] (+499 blocks)" in out
    assert "1,001 to 1,499 are below the start height 1,500" in out


def test_range_inside_the_bundle_holding_a_mid_bundle_start_height_runs(pipe, monkeypatch):
    p, ran, _, _ = pipe
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 1500)
    p.backfill(1500, 1900)
    assert ran == [("bundle", 2, 2)]


def test_nothing_left_once_widened_says_so(pipe, monkeypatch):
    # the only bundle is not ready upstream yet: nothing can run
    _, _, _, ready = pipe
    ready["height"] = 1900
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 1500)
    msg = _refused(pipe, 1500)
    assert "nothing to backfill in [1,500, 1,900] yet" in msg
    assert "run pipe.backfill(1001, 2000) once it is" in msg


def test_widened_end_beyond_what_upstream_has_ready_stops_at_the_last_whole_bundle(pipe, capsys):
    # running the bundle to 4,000 would write the target empty above 3,500 and mark it processed
    p, ran, _, ready = pipe
    ready["height"] = 3500
    p.backfill(1, 3400)
    assert ran == [("bundle", 1, 3)]
    out = capsys.readouterr().out
    assert "the end stops at 3,000" in out
    assert "is only ready up to 3,500; run pipe.backfill(3001, 4000) once it is" in out


def test_automatic_end_stops_at_the_last_whole_bundle_upstream_has(pipe, capsys):
    p, ran, _, ready = pipe
    ready["height"] = 3500
    p.backfill(1)
    assert ran == [("bundle", 1, 3)]
    assert "the end stops at 3,000" in capsys.readouterr().out
