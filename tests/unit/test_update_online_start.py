"""update and the backfill retry sweep below the online start height (blockx/_pipeline.py).

Blocks below a chain's online start height are left to a bundle backfill: the startup catch-up
and the hole repair leave them alone, name the bundle backfill to run and carry on with the rest,
and a backfill does not wait out its retry rounds for a block refused there. The height is the
chain's, read from its trace table, so it holds for a pipeline whose upstream tables are all user
tables too.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import blockdb._grpc_client.blockdb as bdb
from blockx import _pipeline as P
from conftest import REAL_CHAIN_TRACE_TABLE

L = 5001                    # a bundle's first block, as the server always sets it
SOURCE, TARGET = "chain.trace.eth", "chaintabledev.out"
USER_SOURCE = "chaintabledev.src"   # a user table: reports no online start height of its own
REFUSED = ("io error [param_error|grpc:OutOfRange]: block height 4999 is below online start "
           "height 5001 for table chain.trace.eth")


def _triples(lo, hi):
    return [{"id": f"0x{h:x}", "height": h, "timestamp": ""} for h in range(lo, hi + 1)]


@pytest.fixture
def online(monkeypatch):
    monkeypatch.setattr(P, "_online_start_height", lambda name, **k: L if name == SOURCE else 0)


# ---------------------------------------------------------------- the helpers

def test_ranges_are_split_at_the_online_start():
    old, live = P._split_at_online_start([(10, 20), (4990, 5010), (6000, 6100)], L)
    assert old == [(10, 20), (4990, 5000)]
    assert live == [(5001, 5010), (6000, 6100)]


def test_no_online_start_leaves_every_range_per_block():
    assert P._split_at_online_start([(10, 20)], 0) == ([], [(10, 20)])


def test_backfill_calls_are_whole_bundles_merged():
    calls = P._backfill_calls([(10, 20), (900, 1100), (3500, 3500)], L)
    assert calls == ["pipe.backfill(1, 2000)", "pipe.backfill(3001, 4000)"]


def test_backfill_call_for_a_hole_reaching_into_the_online_window_keeps_its_end():
    assert P._backfill_calls([(4500, 5200)], L) == ["pipe.backfill(4001, 5200)"]


def test_the_chains_line_is_read_from_its_registered_trace_table(online, monkeypatch):
    monkeypatch.setattr(P, "_chain_trace_table", REAL_CHAIN_TRACE_TABLE)
    monkeypatch.setattr(P, "_chain_trace_table_cache", {})
    monkeypatch.setattr(bdb, "get_chain", lambda chain: {"id": chain, "trace_tid": SOURCE},
                        raising=False)
    assert P._chain_online_start("eth") == (L, SOURCE)


def test_a_chain_without_a_trace_table_in_the_registry_raises(monkeypatch):
    monkeypatch.setattr(P, "_chain_trace_table", REAL_CHAIN_TRACE_TABLE)
    monkeypatch.setattr(P, "_chain_trace_table_cache", {})
    monkeypatch.setattr(bdb, "get_chain", lambda chain: {"id": chain, "trace_tid": ""},
                        raising=False)
    with pytest.raises(RuntimeError, match="no trace table for chain 'eth'"):
        P._chain_online_start("eth")


# ---------------------------------------------------------------- catch-up

@pytest.fixture
def catch_up(monkeypatch):
    """Run `_catch_up` over a target covered as given; returns the ranges it submitted."""
    def run(covered, latest, source=SOURCE):
        submitted = []
        done = list(covered)

        def run_blocks(triples, *a, **k):
            submitted.append((triples[0]["height"], triples[-1]["height"]))
            done.append(submitted[-1])
            return len(triples), [], 0

        monkeypatch.setattr(P, "_covered_intervals", lambda t: list(done))
        monkeypatch.setattr(P, "_fetch_block_triples", lambda chain, lo, hi: _triples(lo, hi))
        monkeypatch.setattr(P, "run_blocks", run_blocks)
        monkeypatch.setattr(P, "_start_height", lambda name: 0)
        pipe = P.Pipeline(sources=[{"table_id": source}], target=TARGET)
        pipe._ready_height = lambda: latest
        try:
            pipe._catch_up("eth", [], lambda blk: None)
        except RuntimeError as e:
            return submitted, str(e)
        return submitted, None
    return run


def test_catch_up_names_a_hole_below_the_online_start_instead_of_raising(online, catch_up, capsys):
    submitted, err = catch_up([(0, 1499), (2600, 5600)], 5600)
    assert err is None
    assert submitted == [], "no block task may be sent for a height that is always refused"
    out = capsys.readouterr().out
    assert "1,100 unprocessed blocks are below the online start height 5,001 of chain.trace.eth" in out
    assert "pipe.backfill(1001, 3000)" in out
    assert "apart from the blocks below the online start height" in out


def test_catch_up_fills_the_part_of_a_hole_above_the_online_start(online, catch_up, capsys):
    submitted, err = catch_up([(0, 4499)], 5600)
    assert err is None
    assert (submitted[0][0], submitted[-1][1]) == (L, 5600)
    out = capsys.readouterr().out
    assert "501 unprocessed blocks" in out          # only the part below the line is counted
    assert "pipe.backfill(4001, 5000)" in out       # update fills the rest itself


def test_catch_up_names_the_old_holes_once_per_run(online, catch_up, monkeypatch, capsys):
    monkeypatch.setattr(P, "RESCAN_S", 0)           # a rescan after every batch
    monkeypatch.setattr(P, "BATCH", 100)
    submitted, _ = catch_up([(0, 1499), (2600, 4999)], 5600)
    assert len(submitted) > 1, "several rounds, each rescanning the holes"
    assert capsys.readouterr().out.count("unprocessed blocks are below the online start height") == 1


def test_catch_up_fills_holes_inside_the_online_window(online, catch_up):
    submitted, err = catch_up([(0, 5099)], 5600)
    assert err is None
    assert (submitted[0][0], submitted[-1][1]) == (5100, 5600)


def test_catch_up_from_user_tables_still_starts_at_the_chains_line(online, catch_up, capsys):
    # the target is far behind and its upstream is a user table that can be read block by
    # block below the line: update still starts at the line and leaves the rest to a backfill
    submitted, err = catch_up([(0, 999)], 5600, source=USER_SOURCE)
    assert err is None
    assert (submitted[0][0], submitted[-1][1]) == (L, 5600)
    assert "pipe.backfill(1, 5000)" in capsys.readouterr().out


def test_catch_up_without_an_online_start_fills_from_the_bottom(catch_up):
    submitted, err = catch_up([], 600)
    assert err is None and submitted[0][0] == 0


# ---------------------------------------------------------------- hole repair

class Pacer:
    interval_s = 1.0

    @staticmethod
    def rate_for(age):
        return 8.0


@pytest.fixture
def repair(monkeypatch):
    monkeypatch.setattr(P, "_upstream_heights", lambda names, **k: {n: 9000 for n in names})
    monkeypatch.setattr(P, "_covered_intervals",
                        lambda t, **k: [(0, 2999), (3100, 5099), (5200, 9000)])
    monkeypatch.setattr(P, "_fetch_block_triples", lambda chain, lo, hi, **k: _triples(lo, hi))
    return P._HoleRepair(TARGET, "eth", 0, [SOURCE])


def _queued(repair):
    out = []
    while (t := repair.next_triple()) is not None:
        out.append(t["height"])
    return out


def test_repair_leaves_holes_below_the_online_start_alone(online, repair, capsys):
    repair.scan(9000, Pacer.interval_s, Pacer.rate_for)
    assert _queued(repair) == list(range(5100, 5200)), "only the hole in the online window is queued"
    out = capsys.readouterr().out
    assert "100 unprocessed blocks are below the online start height 5,001" in out
    assert "pipe.backfill(2001, 4000)" in out


def test_repair_notice_is_not_repeated_every_scan(online, repair, capsys):
    repair.scan(9000, Pacer.interval_s, Pacer.rate_for)
    capsys.readouterr()
    for _ in range(P.REPAIR_RENOTICE_SCANS - 1):
        repair.scan(9000, Pacer.interval_s, Pacer.rate_for)
    assert "online start height" not in capsys.readouterr().out
    repair.scan(9000, Pacer.interval_s, Pacer.rate_for)
    assert "pipe.backfill(2001, 4000)" in capsys.readouterr().out, "still there: said again"


def test_repair_from_user_tables_still_leaves_old_holes_alone(online, repair, monkeypatch):
    repair.upstream_names = [USER_SOURCE]
    repair.scan(9000, Pacer.interval_s, Pacer.rate_for)
    assert _queued(repair) == list(range(5100, 5200))


def test_repair_without_an_online_start_queues_every_hole(repair, capsys):
    repair.scan(9000, Pacer.interval_s, Pacer.rate_for)
    assert _queued(repair) == list(range(3000, 3100)) + list(range(5100, 5200))
    assert "online start height" not in capsys.readouterr().out


# ---------------------------------------------------------------- backfill: no retry rounds

@pytest.fixture
def backfill(monkeypatch):
    """A backfill of leftover blocks whose failures are scripted: fails[height] = message."""
    fails, runs, slept = {}, [], []

    def run_blocks(triples, *a, **k):
        runs.append([t["height"] for t in triples])
        failed = [(t["height"], "BUILDER_IO_FAILED", fails[t["height"]])
                  for t in triples if t["height"] in fails]
        return len(triples) - len(failed), failed, 0

    monkeypatch.setattr(P, "run_blocks", run_blocks)
    monkeypatch.setattr(P, "_fetch_block_triples", lambda chain, lo, hi, **k: _triples(lo, hi))
    monkeypatch.setattr(P, "_upstream_heights", lambda names: {n: 10_000 for n in names})
    monkeypatch.setattr(P, "_assert_table_exists", lambda *a: None)
    monkeypatch.setattr(P, "_target_kind", lambda t: "block")
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "eth")
    monkeypatch.setattr(P.time, "sleep", lambda s: slept.append(s))
    pipe = P.Pipeline(sources=[{"table_id": SOURCE, "func_id": "f"}], target=TARGET)
    return pipe, fails, runs, slept


def test_a_block_refused_below_the_online_start_is_not_retried(backfill, capsys):
    pipe, fails, runs, slept = backfill
    fails[4999] = REFUSED               # the line moved past it after the range was checked
    result = pipe.backfill(4990, 4999)
    assert runs == [list(range(4990, 5000))], "run once, no retry round"
    assert slept == [] and result.retry_rounds == 0
    assert not result.ok
    assert [(lo, hi) for lo, hi, _c, _m in result.failed_ranges] == [(4999, 4999)]
    assert "pipe.backfill(4001, 5000)" in capsys.readouterr().out


def test_other_failures_are_still_retried_alongside(backfill):
    pipe, fails, runs, slept = backfill
    fails[4999] = REFUSED
    fails[4995] = "worker shut down"
    result = pipe.backfill(4990, 4999)
    assert runs[1:] == [[4995]] * P.RETRY_ROUNDS, "only the ordinary failure is rerun"
    assert sorted(lo for lo, _hi, _c, _m in result.failed_ranges) == [4995, 4999]
