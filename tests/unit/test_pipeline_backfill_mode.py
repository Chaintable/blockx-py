"""Pipeline.backfill(mode=...): direct / if_changed / verify_only.

Whole bundles carry the mode to the worker, which compares them with the table. The block-by-block
part cannot be compared: if_changed leaves the table exactly as direct would, so it writes that
part directly; verify_only writes nothing, so it does not run it. The result says what differed.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _backfill as B
from blockx import _pipeline as P
from blockx._backfill import BackfillFailure, BackfillSummary
from blockx._pipeline import BackfillResult


# ---------------------------------------------------------------- Pipeline.backfill

@pytest.fixture
def run(monkeypatch):
    """A backfill whose upstream is ready up to 6,005. run["summary"] is what the bundle stage
    reports; run["bundle_handler"] / run["block_handlers"] / run["blocks"] record what was sent."""
    run = {"summary": None, "bundle_handler": None, "block_handlers": [], "blocks": [],
           "kind": "block"}
    monkeypatch.delenv("BLOCKDB_DEBUG", raising=False)   # debug_run turns it on

    def bundles(first, last, config, handler, **k):
        run["bundle_handler"] = handler
        summary = run["summary"] or BackfillSummary(total=last - first + 1,
                                                    succeeded=last - first + 1)
        return summary

    def run_blocks(triples, sources, make_handler, **k):
        run["block_handlers"].append(make_handler(triples[0]))
        run["blocks"] += [t["height"] for t in triples]
        return len(triples), [], 0

    monkeypatch.setattr(P, "backfill_block_bundles", bundles)
    monkeypatch.setattr(P, "run_blocks", run_blocks)
    monkeypatch.setattr(P, "_fetch_block_triples",
                        lambda chain, lo, hi, **k: [{"height": h} for h in range(lo, hi + 1)])
    monkeypatch.setattr(P, "_upstream_heights", lambda names: {n: 6005 for n in names})
    monkeypatch.setattr(P, "_chain_online_start", lambda chain, **k: (0, "chain.block.eth"))
    monkeypatch.setattr(P, "_assert_table_exists", lambda *a: None)
    monkeypatch.setattr(P, "_target_kind", lambda t: run["kind"])
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "eth")
    return run


def _pipe():
    return P.Pipeline(sources=[{"table_id": "chain.trace.eth", "func_id": "f"}],
                      target="chaintabledev.out")


def test_an_unknown_mode_is_rejected(run):
    with pytest.raises(ValueError, match="mode must be one of"):
        _pipe().backfill(1, 5000, mode="overwrite")
    assert run["bundle_handler"] is None


@pytest.mark.parametrize("kind", ["normal", "time"])
def test_a_mode_needs_a_block_table_target(run, kind):
    run["kind"] = kind
    with pytest.raises(ValueError, match="only works on a block-table target"):
        _pipe().backfill(1, 5000, mode="if_changed")
    assert run["bundle_handler"] is None


@pytest.mark.parametrize("mode", [None, "", "direct"])
def test_direct_runs_as_before(run, capsys, mode):
    result = _pipe().backfill(1, 6005, mode=mode)
    assert run["bundle_handler"].mode == "direct"
    assert run["blocks"] == list(range(5001, 6006))
    assert result.is_matched is None and result.uncompared_ranges == []
    out = capsys.readouterr().out
    assert "mode " not in out and "_write table" in out


def test_if_changed_compares_bundles_and_writes_the_block_part_directly(run, capsys):
    result = _pipe().backfill(1, 6005, mode="if_changed")
    assert run["bundle_handler"].mode == "if_changed"
    assert run["blocks"] == list(range(5001, 6006))
    assert all(h.mode == "direct" for h in run["block_handlers"])
    assert result.uncompared_ranges == [(5001, 6005)]
    assert result.is_matched is None              # the block part was not compared
    out = capsys.readouterr().out
    assert "mode if_changed: whole bundles are compared" in out
    assert "not compared, written directly" in out
    assert "need the ranges above recomputed" in out


def test_verify_only_does_not_run_the_block_part(run, capsys):
    result = _pipe().backfill(1, 6005, mode="verify_only")
    assert run["bundle_handler"].mode == "verify_only"
    assert run["blocks"] == []
    assert result.uncompared_ranges == [(5001, 6005)]
    out = capsys.readouterr().out
    assert "mode verify_only, nothing written: compared 5 bundles, 5 match, 0 differ" in out
    assert "not compared and not run" in out
    assert "_write table" not in out


def test_verify_only_reports_what_differs(run, capsys):
    run["summary"] = BackfillSummary(total=5, succeeded=5, mismatched_bundles=[2, 3, 5])
    result = _pipe().backfill(1, 5000, mode="verify_only")
    assert result.mismatched_ranges == [(1001, 3000), (4001, 5000)]
    assert result.is_matched is False
    out = capsys.readouterr().out
    assert "compared 5 bundles, 2 match, 3 differ" in out
    assert 'pipe.backfill(start=1001, end=3000, mode="if_changed")' in out


def test_everything_compared_and_equal_is_matched(run):
    result = _pipe().backfill(1, 5000, mode="verify_only")
    assert result.is_matched is True and result.mismatched_ranges == []


def test_a_range_without_a_whole_bundle_says_nothing_was_compared(run, capsys):
    result = _pipe().backfill(5500, 5600, mode="if_changed")
    assert run["bundle_handler"] is None and run["blocks"] == list(range(5500, 5601))
    assert result.is_matched is None and result.uncompared_ranges == [(5500, 5600)]
    out = capsys.readouterr().out
    assert "no whole bundle to compare" in out
    assert "no whole bundle in this range, so nothing was compared" in out
    assert "compared 0 bundles" not in out


# ---------------------------------------------------------------- BackfillResult

def test_failures_keep_the_mode_in_the_rerun_hint():
    result = BackfillResult(
        mode="verify_only", start=1, end=3000, target_table="t",
        bundle_summary=BackfillSummary(total=3, succeeded=2, failed=1, failed_bundles=[2],
                                       failure_details=[BackfillFailure(2, "TIMED_OUT", "")]),
        uncompared_ranges=[])
    assert result.is_matched is None
    assert 'pipe.backfill(start=1001, end=2000, mode="verify_only")' in str(result)


def test_if_changed_with_nothing_different_wrote_nothing():
    result = BackfillResult(mode="if_changed", start=1, end=3000, target_table="t",
                            bundle_summary=BackfillSummary(total=3, succeeded=3),
                            uncompared_ranges=[])
    s = str(result)
    assert result.is_matched is True
    assert "3 unchanged (not written), 0 differ (rewritten)" in s
    assert "_write table" not in s and "recomputed" not in s


# ---------------------------------------------------------------- bundle stage

class _Result:
    def __init__(self, success, handler_result=None, code="", message=""):
        self.task_result = type("TR", (), {"success": success, "failure_code": code,
                                           "failure_message": message})()
        self.handler_result = handler_result


@pytest.fixture
def answers(monkeypatch):
    """answers[bundle_id] is the _Result that bundle comes back with."""
    answers = {}

    class _Task:
        def __init__(self, n):
            self.n = n

        async def submit_async(self, timeout=None, gate=None):
            return answers[self.n]

    monkeypatch.setattr(B.TaskBuilder, "build",
                        staticmethod(lambda call_config=None, handler=None: _Task(call_config.n)))
    monkeypatch.setattr(B, "_check_handler", lambda h: None)
    return answers


class _Cfg:
    def __init__(self, n=None):
        self.n = n

    def for_bundle(self, n):
        return _Cfg(n)


def test_the_bundle_stage_collects_what_differs(answers):
    answers.update({1: _Result(True, {"is_matched": True}),
                    2: _Result(True, {"is_matched": False, "written_rows": 3}),
                    3: _Result(True, {"written_rows": 3}),
                    4: _Result(False, code="TIMED_OUT")})
    summary = B.run_bundle_ids([1, 2, 3, 4], _Cfg(), object(), retry=0, progress=lambda *a: None)
    assert summary.mismatched_bundles == [2]
    assert summary.succeeded == 3 and summary.failed_bundles == [4]


def test_a_retry_adds_what_it_found_different():
    summary = BackfillSummary(total=3, succeeded=2, failed=1, failed_bundles=[3],
                              mismatched_bundles=[1])
    summary.merge_retry(BackfillSummary(total=1, succeeded=1, mismatched_bundles=[3]))
    assert summary.mismatched_bundles == [1, 3] and summary.failed_bundles == []


def test_rows_the_comparison_cannot_hash_do_not_abort_the_run(answers):
    message = "hash bundle 1 rows of t (cause: bundle digest row 3: id: unsafe id)"
    answers.update({1: _Result(False, code="PLUGIN_FAILED", message=message),
                    2: _Result(True, {"is_matched": True})})
    summary = B.run_bundle_ids([1, 2], _Cfg(), object(), retry=0, progress=lambda *a: None,
                               abort_if_first_fails=True)
    assert summary.failed_bundles == [1] and summary.succeeded == 1


def test_a_table_that_cannot_be_compared_still_aborts_the_run(answers):
    answers.update({1: _Result(False, code="PLUGIN_FAILED",
                               message="mode if_changed cannot compare t"),
                    2: _Result(True, {"is_matched": True})})
    with pytest.raises(RuntimeError, match="this table cannot be compared"):
        B.run_bundle_ids([1, 2], _Cfg(), object(), retry=0, progress=lambda *a: None,
                         abort_if_first_fails=True)


# ---------------------------------------------------------------- debug
# Debug (BLOCKDB_DEBUG) writes nothing. A worker that supports it still compares (if_changed as
# verify_only) and returns is_matched; an older one only previews and returns none.

@pytest.fixture
def debug_run(run, monkeypatch):
    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    return run


def test_debug_if_changed_reports_what_a_real_run_would_rewrite(debug_run, capsys):
    debug_run["summary"] = BackfillSummary(total=5, succeeded=5, mismatched_bundles=[2])
    result = _pipe().backfill(1, 6005, mode="if_changed")
    assert debug_run["bundle_handler"].debug and result.debug
    assert result.is_matched is False and result.mismatched_ranges == [(1001, 2000)]
    out = capsys.readouterr().out
    assert "debug: nothing is written" in out
    assert "cannot be compared and are only previewed" in out
    assert "mode if_changed (debug), nothing written: compared 5 bundles, 4 match, 1 differ" in out
    assert "differing height ranges (a run without debug rewrites them):" in out
    assert "not compared, only previewed (block by block" in out
    assert "worker previewed" in out
    for wrong in ("rewritten", "written directly", "recomputed", "_write table",
                  "rows written"):
        assert wrong not in out, wrong


def test_debug_on_a_worker_that_does_not_compare_says_so(debug_run, capsys):
    debug_run["summary"] = BackfillSummary(total=5, succeeded=5,
                                           uncompared_bundles=[1, 2, 3, 4, 5])
    result = _pipe().backfill(1, 5000, mode="if_changed")
    assert result.is_matched is None
    out = capsys.readouterr().out
    assert "compared 0 bundles, 0 match, 0 differ" in out
    assert "5 bundles were not compared" in out
    assert "5 match" not in out and "unchanged" not in out


def test_debug_verify_only_says_to_turn_debug_off_to_rewrite(debug_run, capsys):
    debug_run["summary"] = BackfillSummary(total=5, succeeded=5, mismatched_bundles=[3])
    _pipe().backfill(1, 5000, mode="verify_only")
    out = capsys.readouterr().out
    assert "mode verify_only (debug), nothing written" in out
    assert "rewrite only these (with debug off):" in out
    assert 'pipe.backfill(start=2001, end=3000, mode="if_changed")' in out


def test_debug_direct_says_rows_were_only_previewed(debug_run, capsys):
    result = _pipe().backfill(1, 6005)
    assert result.debug and result.is_matched is None
    out = capsys.readouterr().out
    assert "worker previewed 0 rows (debug, nothing written)" in out
    assert "rows written" not in out and "_write table" not in out


def test_without_debug_the_summary_is_unchanged(run, monkeypatch, capsys):
    monkeypatch.delenv("BLOCKDB_DEBUG", raising=False)
    run["summary"] = BackfillSummary(total=5, succeeded=5, mismatched_bundles=[2])
    result = _pipe().backfill(1, 6005, mode="if_changed")
    assert not result.debug
    out = capsys.readouterr().out
    assert "debug" not in out
    assert "compared 5 bundles, 4 unchanged (not written), 1 differ (rewritten)" in out
    assert "rewritten height ranges:" in out and "written directly" in out


def test_the_bundle_stage_collects_bundles_returned_without_a_comparison(answers):
    from blockx._handler import BlockTableWriteHandler
    answers.update({1: _Result(True, {"written_rows": 3, "finish_time": "t"}),
                    2: _Result(True, {"is_matched": False, "written_rows": 3}),
                    3: _Result(True, {"is_matched": True, "written_rows": 3})})
    handler = BlockTableWriteHandler(target="t", mode="if_changed", debug=True)
    summary = B.run_bundle_ids([1, 2, 3], _Cfg(), handler, retry=0, progress=lambda *a: None)
    assert summary.uncompared_bundles == [1] and summary.mismatched_bundles == [2]


def test_a_direct_handler_has_nothing_uncompared(answers):
    from blockx._handler import BlockTableWriteHandler
    answers.update({1: _Result(True, {"written_rows": 3})})
    summary = B.run_bundle_ids([1], _Cfg(), BlockTableWriteHandler(target="t", debug=True),
                               retry=0, progress=lambda *a: None)
    assert summary.uncompared_bundles == []


def test_a_retry_adds_what_it_could_not_compare():
    summary = BackfillSummary(total=2, succeeded=1, failed=1, failed_bundles=[2],
                              uncompared_bundles=[1])
    summary.merge_retry(BackfillSummary(total=1, succeeded=1, uncompared_bundles=[2]))
    assert summary.uncompared_bundles == [1, 2]
