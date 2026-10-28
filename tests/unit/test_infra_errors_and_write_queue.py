"""Two update failures that were the infrastructure's, not the user's.

1. CALL_FAILED raised by a node RPC (a 5xx / gateway timeout) or by a block the node says is not
   canonical is explained as such, not as "fix the function".
2. A height failing because blockdb's async write queue for the target is full keeps retrying past
   the retry budget instead of taking the instance down -- including when the worker's message is
   long enough that cutting it to one line drops the "limit exceeded" marker.

No network: every task and the clock are replaced.
"""

import asyncio
import contextlib

import pytest

from blockx import _block_backfill as bb
from blockx._block_pacer import is_write_queue_full
from blockx._failure_codes import meaning, with_meaning

NODE_504 = ('noderpc: http status 504: {"jsonrpc":"2.0","error":{"code":-41002,'
            '"message":"server error","data":"reverse proxy gateway timeout"},"id":1}')
NOT_CANONICAL = ("jsonrpc error code -39007: block "
                 "0xf1bf206ee114e469bf86880389163e2a3fdb1d2f30f943884671cca05831cb0f is invalid")
# What the worker sends for a full write queue: the marker comes after a long prefix, past the
# one-line limit.
QUEUE_FULL = ("plugin error [plugin_execution] BlockTableWriteHandler: write to "
              "balance.pool_raw_balance.base failed (cause: io error [retryable_io|"
              "grpc:ResourceExhausted]: blockdb adapter: write: upsert block table "
              "\"balance.pool_raw_balance.base\": rpc error: code = ResourceExhausted desc = "
              + "x" * 200 + " async queue table memory limit exceeded)")


# ---------------------------------------------------------------- 1. explanations

def test_a_node_gateway_timeout_is_not_blamed_on_the_function():
    text = meaning("CALL_FAILED", NODE_504)
    assert "not a bug in your function" in text
    assert "Fix the function" not in text


def test_a_non_canonical_block_points_at_the_source_table():
    text = meaning("CALL_FAILED", NOT_CANONICAL)
    assert "reorged out" in text and "source table" in text
    assert "Fix the function" not in text


def test_an_ordinary_exception_still_says_fix_the_function():
    text = meaning("CALL_FAILED", "KeyError: 'amount'")
    assert text == meaning("CALL_FAILED")
    assert "Fix the function" in text


def test_the_message_only_refines_call_failed():
    assert meaning("TIMED_OUT", NODE_504) == meaning("TIMED_OUT")
    assert with_meaning("CALL_FAILED", NODE_504).startswith("CALL_FAILED (a chain node RPC")


def test_block_backfill_error_uses_the_message():
    err = bb.BlockBackfillError(26275957, "CALL_FAILED", NOT_CANONICAL)
    assert "reorged out" in str(err)
    assert "Fix the function" not in str(err)


# ---------------------------------------------------------------- 2. write queue full

class Clock:
    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now

    def sleep(self, s):
        self.now += s


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(bb, "time", c)

    async def _sleep(s):
        c.sleep(s)

    monkeypatch.setattr(bb.asyncio, "sleep", _sleep)
    return c


class Result:
    def __init__(self, ok, code="", message="", retryable=True):
        self.task_result = type("TR", (), {"success": ok, "failure_code": code,
                                           "failure_message": message,
                                           "retryable": retryable})()
        self.handler_result = {"written_rows": 5} if ok else None


def tasks(monkeypatch, clock, failing_for_s, code="PLUGIN_FAILED", message=QUEUE_FULL,
          retryable=True):
    """Tasks fail with `message` until `failing_for_s` seconds have passed, then succeed."""
    start = clock.now
    calls = [0]

    class FakeTask:
        def submit(self, timeout=None):
            calls[0] += 1
            if clock.now - start < failing_for_s:
                return Result(False, code, message, retryable)
            return Result(True)

        async def submit_async(self, timeout=None, gate=None):
            return self.submit()

    monkeypatch.setattr(bb, "_build_task", lambda *a: FakeTask())
    return calls


TRIPLE = {"id": "0xabc", "height": 36287006, "timestamp": "2026-10-24T00:00:00Z"}


def test_the_short_message_keeps_the_queue_full_marker():
    ok, code, msg, _w, deterministic = bb._judge(Result(False, "PLUGIN_FAILED", QUEUE_FULL))
    assert len(msg) <= 300 and is_write_queue_full(msg)
    assert (ok, code, deterministic) == (False, "PLUGIN_FAILED", False)


def test_a_full_queue_is_never_cut_short_as_deterministic():
    *_, deterministic = bb._judge(Result(False, "PLUGIN_FAILED", QUEUE_FULL, retryable=False))
    assert deterministic is False


def test_realtime_waits_out_a_queue_that_stays_full_past_the_budget(monkeypatch, clock, capsys):
    tasks(monkeypatch, clock, failing_for_s=bb.RETRY_BUDGET_S * 2)
    assert bb.run_one_block(TRIPLE, [], lambda t: None) == TRIPLE["height"]
    assert clock.now - 1000.0 >= bb.RETRY_BUDGET_S * 2
    out = capsys.readouterr().out
    assert "waiting for it to drain" in out


def test_catch_up_waits_it_out_too(monkeypatch, clock):
    tasks(monkeypatch, clock, failing_for_s=bb.RETRY_BUDGET_S * 2)
    out = asyncio.run(bb._run_one_block_async(TRIPLE, [], lambda t: None, 3, None, None,
                                              budget_s=bb.RETRY_BUDGET_S))
    assert out[1] is True


def test_other_failures_still_give_up_at_the_budget(monkeypatch, clock):
    tasks(monkeypatch, clock, failing_for_s=10**9, code="TIMED_OUT", message="slow")
    with pytest.raises(bb.BlockBackfillError):
        bb.run_one_block(TRIPLE, [], lambda t: None)
    spent = clock.now - 1000.0
    assert bb.RETRY_BUDGET_S <= spent < bb.RETRY_BUDGET_S + bb.RETRY_BACKOFF_MAX_S


def test_a_different_failure_after_the_budget_ends_the_wait(monkeypatch, clock):
    start = clock.now
    phase_two = start + bb.RETRY_BUDGET_S * 2

    class FakeTask:
        def submit(self, timeout=None):
            if clock.now < phase_two:
                return Result(False, "PLUGIN_FAILED", QUEUE_FULL)
            return Result(False, "TIMED_OUT", "slow")

    monkeypatch.setattr(bb, "_build_task", lambda *a: FakeTask())
    with pytest.raises(bb.BlockBackfillError) as info:
        bb.run_one_block(TRIPLE, [], lambda t: None)
    assert info.value.code == "TIMED_OUT"
    assert clock.now - phase_two <= bb.RETRY_BACKOFF_MAX_S


def test_attempt_count_mode_does_not_wait(monkeypatch, clock):
    """backfill's tail sweep retries by attempt count and collects failures; it is left alone."""
    calls = tasks(monkeypatch, clock, failing_for_s=10**9)
    out = bb._run_one_block(TRIPLE, [], lambda t: None, 3, None, budget_s=None)
    assert out[1] is False and calls[0] == 4


def test_the_pacer_is_told_it_is_backpressure(monkeypatch, clock):
    """The pacer halves its ceiling on a full queue; it only knows from the short message."""
    seen = []

    class FakePacer:
        @contextlib.asynccontextmanager
        async def slot(self):
            yield

        def record(self, wall, ok, msg=""):
            seen.append((ok, msg))

    tasks(monkeypatch, clock, failing_for_s=5)
    asyncio.run(bb._run_one_block_async(TRIPLE, [], lambda t: None, 3, None, None,
                                        budget_s=bb.RETRY_BUDGET_S, pacer=FakePacer()))
    failures = [msg for ok, msg in seen if not ok]
    assert failures and all(is_write_queue_full(m) for m in failures)
