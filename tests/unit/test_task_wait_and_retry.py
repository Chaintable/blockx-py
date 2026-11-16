"""Waiting for a task and retrying it: the fixes that keep a backfill from running work twice,
skipping heights, hanging, or spending a quarter of an hour on an error that will not go away.

1. With no execution limit the client waits as long as the worker may run a task (8h), not 1h.
2. The backfill tail reports heights chain.block has no row for, instead of skipping them.
3. A failure the worker marks deterministic gets a three-minute retry budget, not fifteen.
5. ReserveWorkerSlot carries a deadline.

No network: every RPC and the clock are replaced.
"""

import asyncio

import grpc
import pytest

from blockx import _block_backfill as bb
from blockx import _pipeline as P
from blockx._grpc_client.blockx import task as T
from blockx._grpc_client.blockx import task_async as TA


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details=""):
        self._code, self._details = code, details

    def code(self):
        return self._code

    def details(self):
        return self._details




class Clock:
    def __init__(self):
        self.now = 1000.0
        self.slept = []

    def monotonic(self):
        return self.now

    def time(self):
        return self.now

    def sleep(self, s):
        self.slept.append(s)
        self.now += s


# ---------------------------------------------------------------- 1. client wait ceiling

def test_client_waits_as_long_as_the_worker_may_run_a_task():
    """1h against the worker's 8h made the client give up on bundles that were still running."""
    assert T.CLIENT_WAIT_CEILING >= T.WORKER_MAX_TASK_S


# ---------------------------------------------------------------- 5. reserve deadline

def test_reserve_carries_a_deadline(monkeypatch):
    seen = []

    class Resp:
        slot_id = "s1"
        worker_addr = "w"

    class Stub:
        def __init__(self, channel):
            pass

        def ReserveWorkerSlot(self, req, timeout=None):
            seen.append(timeout)
            return Resp()

    monkeypatch.setitem(T._COORDINATOR_STUBS, T.CLUSTER_BLOCK, (Stub, lambda task_id: None))
    monkeypatch.setattr(T.connection, "coordinator_channel", lambda: None)
    T.reserve_worker_slot("t1")
    assert seen == [T.RESERVE_RPC_TIMEOUT_S]


def test_a_reserve_that_keeps_timing_out_raises_instead_of_hanging(monkeypatch):
    clock = Clock()

    class Stub:
        def __init__(self, channel):
            pass

        def ReserveWorkerSlot(self, req, timeout=None):
            clock.now += timeout
            raise FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED, "deadline exceeded")

    monkeypatch.setitem(T._COORDINATOR_STUBS, T.CLUSTER_BLOCK, (Stub, lambda task_id: None))
    monkeypatch.setattr(T.connection, "coordinator_channel", lambda: None)
    monkeypatch.setattr(T, "time", clock)
    with pytest.raises(grpc.RpcError) as info:
        T.reserve_worker_slot("t1", timeout=30.0)
    assert info.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED


def test_the_async_reserve_carries_a_deadline(monkeypatch):
    seen = []

    class Resp:
        slot_id = "s1"
        worker_addr = "w"

    class Stub:
        def __init__(self, channel):
            pass

        async def ReserveWorkerSlot(self, req, timeout=None):
            seen.append(timeout)
            return Resp()

    monkeypatch.setitem(TA._COORDINATOR_STUBS, T.CLUSTER_BLOCK, (Stub, lambda task_id: None))
    monkeypatch.setattr(TA.connection, "coordinator_channel_async", lambda: None)
    asyncio.run(TA.reserve_slot("t1"))
    assert seen == [T.RESERVE_RPC_TIMEOUT_S]


# ---------------------------------------------------------------- 3. deterministic failures

class Result:
    def __init__(self, code, retryable):
        self.task_result = type("TR", (), {"success": False, "failure_code": code,
                                           "retryable": retryable})()
        self.handler_result = None


@pytest.fixture
def block_clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(bb, "time", c)

    async def _sleep(s):
        c.sleep(s)

    monkeypatch.setattr(bb.asyncio, "sleep", _sleep)
    return c


def failing_with(monkeypatch, code, retryable):
    calls = [0]

    class FakeTask:
        def submit(self, timeout=None):
            calls[0] += 1
            return Result(code, retryable)

        async def submit_async(self, timeout=None, gate=None):
            return self.submit()

    monkeypatch.setattr(bb, "_build_task", lambda *a: FakeTask())
    return calls


TRIPLE = {"id": "0xabc", "height": 7, "timestamp": "2026-10-21T00:00:00Z"}


def test_a_function_error_stops_after_three_minutes(monkeypatch, block_clock):
    failing_with(monkeypatch, "CALL_FAILED", retryable=False)
    out = bb._run_one_block(TRIPLE, [], lambda t: None, 3, None, budget_s=bb.RETRY_BUDGET_S)
    assert out[1] is False and out[2] == "CALL_FAILED"
    spent = block_clock.now - 1000.0
    assert bb.DETERMINISTIC_BUDGET_S <= spent < bb.DETERMINISTIC_BUDGET_S + bb.RETRY_BACKOFF_MAX_S


def test_the_async_runner_stops_early_too(monkeypatch, block_clock):
    failing_with(monkeypatch, "PLUGIN_FAILED", retryable=False)
    out = asyncio.run(bb._run_one_block_async(TRIPLE, [], lambda t: None, 3, None, None,
                                              budget_s=bb.RETRY_BUDGET_S))
    assert out[1] is False
    assert block_clock.now - 1000.0 < bb.DETERMINISTIC_BUDGET_S + bb.RETRY_BACKOFF_MAX_S


@pytest.mark.parametrize("code,retryable", [
    ("CALL_FAILED", True),            # e.g. the executor was lost mid-call
    ("WATCH_DISCONNECTED", False),    # marked not retryable, but a resubmit fixes it
    ("TIMED_OUT", True),
])
def test_other_failures_keep_the_full_budget(monkeypatch, block_clock, code, retryable):
    failing_with(monkeypatch, code, retryable)
    bb._run_one_block(TRIPLE, [], lambda t: None, 3, None, budget_s=bb.RETRY_BUDGET_S)
    assert block_clock.now - 1000.0 >= bb.RETRY_BUDGET_S


def test_attempt_count_mode_is_unchanged(monkeypatch, block_clock):
    calls = failing_with(monkeypatch, "CALL_FAILED", retryable=False)
    bb._run_one_block(TRIPLE, [], lambda t: None, 3, None, budget_s=None)
    assert calls[0] == 4


def test_the_retry_notice_states_the_short_budget(monkeypatch, block_clock, capsys):
    failing_with(monkeypatch, "CALL_FAILED", retryable=False)
    bb._run_one_block(TRIPLE, [], lambda t: None, 3, None, budget_s=bb.RETRY_BUDGET_S)
    lines = [l for l in capsys.readouterr().out.splitlines() if "retrying" in l]
    assert lines and all("giving up after 3 minutes)" in l for l in lines)


# ---------------------------------------------------------------- 2. backfill tail holes

@pytest.fixture
def tail(monkeypatch):
    """Pipeline.backfill over [101, 150] (inside one bundle, so it is all tail), with chain.block
    served from `rows` and every submitted height recorded in `ran`."""
    rows = {h: {"id": f"0x{h:x}", "height": h, "timestamp": "t"} for h in range(101, 151)}
    ran = []

    def fetch(chain, lo, hi, **k):
        return [rows[h] for h in range(lo, hi + 1) if h in rows]

    def run_blocks(triples, *a, **k):
        ran.extend(t["height"] for t in triples)
        return len(triples), [], 0

    monkeypatch.setattr(P, "_fetch_block_triples", fetch)
    monkeypatch.setattr(P, "run_blocks", run_blocks)
    monkeypatch.setattr(P, "_upstream_heights", lambda names: {n: 10_000 for n in names})
    monkeypatch.setattr(P, "_assert_table_exists", lambda *a: None)
    monkeypatch.setattr(P, "_target_kind", lambda t: "block")
    monkeypatch.setattr(P.Pipeline, "_origin_height", lambda self: 0)
    monkeypatch.setattr(P, "_online_start_height", lambda name: 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "eth")
    monkeypatch.setattr(P, "CHAIN_BLOCK_WAIT_S", 0)
    monkeypatch.setattr(P, "RETRY_WAIT_S", 0)
    pipe = P.Pipeline(sources=[{"table_id": "chain.trace.eth", "func_id": "f"}],
                      target="chaintabledev.out")
    return pipe, rows, ran


def test_heights_chain_block_lacks_are_reported_not_skipped(tail, capsys):
    pipe, rows, ran = tail
    for h in (120, 121, 122):
        del rows[h]
    result = pipe.backfill(101, 150)
    assert not result.ok
    assert [(lo, hi, code) for lo, hi, code, _m in result.failed_ranges] == [
        (120, 122, P.CHAIN_BLOCK_MISSING)]
    assert sorted(ran) == [h for h in range(101, 151) if h not in (120, 121, 122)]


def test_a_height_chain_block_catches_up_on_is_retried(tail, monkeypatch):
    pipe, rows, ran = tail
    late = rows.pop(150)                       # the head: chain.block one block behind
    real_sleep = P.time.sleep

    def sleep(s):                              # by the retry round it has caught up
        rows[150] = late
        real_sleep(0)

    monkeypatch.setattr(P.time, "sleep", sleep)
    result = pipe.backfill(101, 150)
    assert result.ok
    assert sorted(ran) == list(range(101, 151))
