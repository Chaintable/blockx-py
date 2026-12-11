"""Failure codes are shown with what they mean, so a user can tell their bug from upstream lag
from a cluster hiccup, and whether a rerun will help. The code and message stay as they were."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _backfill as B
from blockx._block_backfill import BlockBackfillError
from blockx._failure_codes import meaning, meaning_lines, with_meaning
from blockx._pipeline import BackfillResult


def test_known_and_unknown_codes():
    assert meaning("TIMED_OUT").startswith("it did not finish within the task time limit")
    assert meaning("SOMETHING_NEW") == ""
    assert meaning(None) == ""
    assert with_meaning("SOMETHING_NEW") == "SOMETHING_NEW"
    assert with_meaning("WORKER_SHUTDOWN").startswith("WORKER_SHUTDOWN (the worker running it")


def test_summary_lines_skip_unknown_codes_and_repeat_none():
    lines = meaning_lines(["CALL_FAILED", "SOMETHING_NEW", "CALL_FAILED", "TIMED_OUT"])
    assert [line.split(":")[0].strip() for line in lines] == ["CALL_FAILED", "TIMED_OUT"]


# ---------------------------------------------------------------- bundle backfill

class _Result:
    def __init__(self, success, code="", message=""):
        self.task_result = type("TR", (), {"success": success, "failure_code": code,
                                           "failure_message": message})()
        self.handler_result = {"written_rows": 3} if success else None


@pytest.fixture
def codes(monkeypatch):
    """codes[bundle_id] is the failure code that bundle comes back with, or (code, message)
    (absent = success)."""
    codes = {}

    class _Task:
        def __init__(self, bundle_id):
            self.bundle_id = bundle_id

        async def submit_async(self, timeout=None, gate=None):
            failure = codes.get(self.bundle_id)
            code, message = failure if isinstance(failure, tuple) else (failure, "")
            return _Result(code is None, code or "", message)

    monkeypatch.setattr(B.TaskBuilder, "build",
                        staticmethod(lambda call_config=None, handler=None: _Task(call_config.n)))
    monkeypatch.setattr(B, "_check_handler", lambda h: None)
    monkeypatch.setattr(B, "_check_concurrency", lambda c: 4)
    return codes


class _Cfg:
    def __init__(self, n=None):
        self.n = n

    def for_bundle(self, n):
        return _Cfg(n)


class _Handler:
    target = "demo.out"

    def to_proto_type(self):
        return "BlockTableWriteHandler"


def test_live_output_explains_each_code_once(codes, capsys):
    codes.update({n: "TIMED_OUT" for n in range(100, 105)})

    summary = B.run_bundle_ids(range(100, 105), _Cfg(), _Handler(), retry=0)

    out = capsys.readouterr().out
    assert out.count("failed: TIMED_OUT") == 5                   # every failure still listed
    assert out.count("TIMED_OUT: it did not finish") == 1        # the meaning only once
    assert "    TIMED_OUT: it did not finish" in str(summary)   # and again in the summary


def test_first_bundle_abort_says_what_the_code_means(codes):
    codes.update({100: "BUNDLE_HASH_NOT_READY"})

    with pytest.raises(RuntimeError) as info:
        B.run_bundle_ids(range(100, 103), _Cfg(), _Handler(), retry=0, abort_if_first_fails=True)

    assert ("the first bundle (100) failed: BUNDLE_HASH_NOT_READY (the source table has not "
            "finished this bundle yet. Rerun later.)") in str(info.value)


def test_live_output_explains_by_message_once_per_explanation(codes, capsys):
    """One code can mean different things: each distinct explanation is printed once."""
    codes.update({100: ("PLUGIN_FAILED", "column x not found"),
                  101: ("PLUGIN_FAILED", "mode verify_only cannot compare demo.out"),
                  102: ("PLUGIN_FAILED", "mode verify_only cannot compare demo.out")})

    B.run_bundle_ids(range(100, 103), _Cfg(), _Handler(), retry=0)

    out = capsys.readouterr().out
    assert out.count("PLUGIN_FAILED: writing your function's output") == 1
    assert out.count("PLUGIN_FAILED: this table cannot be compared") == 1


def test_first_bundle_abort_explains_by_message(codes):
    codes.update({100: ("PLUGIN_FAILED", "mode if_changed cannot compare demo.out")})

    with pytest.raises(RuntimeError) as info:
        B.run_bundle_ids(range(100, 103), _Cfg(), _Handler(), retry=0, abort_if_first_fails=True)

    assert "failed: PLUGIN_FAILED (this table cannot be compared" in str(info.value)


# ---------------------------------------------------------------- per-block paths

def test_block_backfill_error_says_what_the_code_means():
    err = BlockBackfillError(123, "PLUGIN_FAILED", "column x not found")

    assert str(err).startswith("block 123 backfill failed (still failing after retries): "
                               "PLUGIN_FAILED column x not found -- PLUGIN_FAILED: writing your "
                               "function's output to the target table failed")
    assert err.code == "PLUGIN_FAILED" and err.message == "column x not found"


def test_pipeline_summary_explains_the_failure_causes():
    result = BackfillResult(start=1, end=10, target_table="demo.out",
                            tail_failures=[(5, "WORKER_SHUTDOWN", ""), (6, "SOMETHING_NEW", "")])

    s = str(result)

    assert "    WORKER_SHUTDOWN: the worker running it restarted" in s
    assert "SOMETHING_NEW:" not in s
