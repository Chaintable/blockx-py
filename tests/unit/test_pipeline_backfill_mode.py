"""Pipeline.backfill(mode=...): direct / if_changed / verify_only.

Whole bundles carry the mode to the worker, which compares them with the table. The block-by-block
part cannot be compared: if_changed leaves the table exactly as direct would, so it writes that
part directly; verify_only writes nothing, so it does not run it. The result says what differed.
"""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _backfill as B
from blockx import _pipeline as P
from blockx import _task as T
from blockx._grpc_client.blockx import task  # noqa: F401 -- adds the generated protobuf path
import blockx_pb2
from blockx._backfill import BackfillFailure, BackfillSummary
from blockx._pipeline import BackfillResult


# ---------------------------------------------------------------- Pipeline.backfill

@pytest.fixture
def run(monkeypatch):
    """A backfill whose upstream is ready up to 6,005. run["summary"] is what the bundle stage
    reports; run["bundle_handler"] / run["block_handlers"] / run["blocks"] record what was sent."""
    run = {"summary": None, "bundle_handler": None, "block_handlers": [], "blocks": [],
           "kind": "block"}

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


@pytest.fixture
def debug_worker(run, monkeypatch):
    """Exercise the real bundle submission and result parsing with a mix of worker versions."""
    replies = {}

    async def submit(dto, **kwargs):
        config = json.loads(dto.function_call_config.config)
        assert json.loads(dto.result_handler.config)["debug"] is True
        response = blockx_pb2.GetTaskResultResponse(task_id=dto.task_id, state="DONE")
        response.result.success = True
        plugin = response.result.execute_result.plugin_results.add()
        plugin.plugin_name = dto.result_handler.type
        plugin.success = True
        plugin.result = json.dumps(replies[config["bundleId"]]).encode()
        return response

    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    monkeypatch.setattr(P, "backfill_block_bundles", B.backfill_block_bundles)
    monkeypatch.setattr(T._client, "submit_and_wait_async", submit)
    return replies


@pytest.mark.parametrize("mode", ["if_changed", "verify_only"])
@pytest.mark.parametrize("matched, expected", [(True, None), (False, False)])
def test_debug_comparison_tracks_missing_worker_results(debug_worker, capsys, mode, matched, expected):
    debug_worker.update({1: {"is_matched": matched, "written_rows": 3},
                         2: {"written_rows": 7, "finish_time": "preview"},
                         3: {"is_matched": None},
                         4: {"is_matched": True, "written_rows": 5}})
    result = _pipe().backfill(1, 4000, mode=mode)
    assert result.ok and result.is_matched is expected
    assert result.mismatched_ranges == ([] if matched else [(1, 1000)])
    assert result.uncompared_ranges == [(1001, 3000)]
    assert result.bundle_summary.uncompared_bundles == [2, 3]
    assert result.written_rows == result.bundle_summary.written_rows == 15
    assert "15 rows previewed" in str(result) and "15 rows previewed" in str(result.bundle_summary)
    out = capsys.readouterr().out + str(result.bundle_summary)
    counts = "2 match, 0 differ" if matched else "1 match, 1 differ"
    assert f"compared 2 bundles, {counts}" in out
    assert "is_matched" in out and "[1,001, 3,000]" in out
    assert "rewritten" not in out and "recomputed" not in out and "_write table" not in out
    assert "rewrite only" not in out and "rows written" not in out


@pytest.mark.parametrize("mode", ["if_changed", "verify_only"])
def test_debug_reports_matches_only_for_a_fully_compared_range(debug_worker, mode):
    debug_worker.update({1: {"is_matched": True}, 2: {"is_matched": True}})
    assert _pipe().backfill(1, 2000, mode=mode).is_matched is True
    debug_worker.update({1: {"written_rows": 2}, 2: {"written_rows": 4}})
    result = _pipe().backfill(1, 2000, mode=mode)
    assert result.is_matched is None and result.uncompared_ranges == [(1, 2000)]
    assert result.written_rows == 6
    assert "compared 0 bundles" in str(result)


@pytest.mark.parametrize("kind, mode", [
    ("block", "if_changed"), ("block", "direct"), ("normal", "direct"), ("time", "direct"),
])
def test_debug_counts_bundle_and_block_previews(run, debug_worker, capsys, monkeypatch, kind, mode):
    run["kind"] = kind
    debug_worker[1] = {"written_rows": 5}
    if mode == "if_changed":
        debug_worker[1]["is_matched"] = False

    def preview(triples, sources, make_handler, **kwargs):
        handler = make_handler(triples[0])
        assert handler.debug and getattr(handler, "mode", "direct") == "direct"
        return len(triples), [], 12

    monkeypatch.setattr(P, "run_blocks", preview)
    result = _pipe().backfill(1, 1002, mode=mode)
    assert result.tail_done == 2 and result.tail_written_rows == 12
    assert result.bundle_summary.written_rows == 5 and result.written_rows == 17
    assert result.uncompared_ranges == ([(1001, 1002)] if mode == "if_changed" else [])
    out = capsys.readouterr().out
    assert "17 rows previewed" in out and "rows written" not in out
    assert "written directly" not in out and "rewritten" not in out and "_write table" not in out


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


def test_recovered_preview_remains_uncompared():
    summary = BackfillSummary(total=3, succeeded=2, failed=1, failed_bundles=[1],
                              uncompared_bundles=[3], debug=True, written_rows=8)
    summary.merge_retry(BackfillSummary(total=1, succeeded=1, uncompared_bundles=[1], debug=True,
                                        written_rows=3))
    assert summary.ok and summary.uncompared_bundles == [1, 3]
    assert summary.written_rows == 11


@pytest.mark.parametrize("mode", ["verify_only", "if_changed"])
def test_result_tracks_a_preview_merged_after_backfill(mode):
    summary = BackfillSummary(total=2, succeeded=1, failed=1, failed_bundles=[2], debug=True,
                              failure_details=[BackfillFailure(2, "TIMED_OUT", "")], written_rows=5)
    result = BackfillResult(mode=mode, debug=True, bundle_summary=summary, uncompared_ranges=[])
    assert not result.ok and result.is_matched is None and result.uncompared_ranges == []

    summary.merge_retry(BackfillSummary(total=1, succeeded=1, uncompared_bundles=[2], debug=True,
                                        written_rows=3))
    assert result.ok and result.failed_ranges == [] and result.written_rows == 8
    assert result.is_matched is None
    assert result.uncompared_ranges == [(1001, 2000)]
    assert "compared 1 bundles, 1 match, 0 differ" in str(result)
    assert "[1,001, 2,000]" in str(result)


def test_merged_match_completes_coverage_with_no_block_ranges():
    summary = BackfillSummary(total=1, failed=1, failed_bundles=[1], debug=True,
                              failure_details=[BackfillFailure(1, "TIMED_OUT", "")])
    result = BackfillResult(mode="verify_only", debug=True, bundle_summary=summary)
    assert result.uncompared_ranges is None and result.is_matched is None
    summary.merge_retry(BackfillSummary(total=1, succeeded=1, debug=True))
    assert result.ok and result.is_matched is True


def test_merged_preview_joins_existing_ranges_and_preserves_known_difference():
    summary = BackfillSummary(total=3, succeeded=2, failed=1, failed_bundles=[3], debug=True,
                              mismatched_bundles=[1], uncompared_bundles=[2])
    blocks = [(3001, 3005)]
    result = BackfillResult(mode="if_changed", debug=True, bundle_summary=summary,
                            uncompared_ranges=blocks)
    assert result.uncompared_ranges == [(1001, 2000), (3001, 3005)]
    summary.merge_retry(BackfillSummary(total=1, succeeded=1, uncompared_bundles=[3], debug=True))
    assert result.is_matched is False and result.mismatched_ranges == [(1, 1000)]
    assert result.uncompared_ranges == [(1001, 3005)]
    assert blocks == [(3001, 3005)]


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
