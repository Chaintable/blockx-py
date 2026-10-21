"""The proxy's per-instance rate limit shares FAILED_PRECONDITION with "your slot is dead";
reserve must queue on the first and give up the slot only on the second.

Local only (test files are not committed in this repo).
"""
import sys

import grpc

from blockx._grpc_client.blockx import task


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


RATE_LIMIT = FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded")
SLOT_LOST = FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "slot not in ALLOCATED state")
THROTTLED = FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED,
                         "throttled for compute operation on service blockx_worker")


def test_tells_the_two_failed_preconditions_apart():
    assert task.is_rate_limited(RATE_LIMIT)
    assert not task.is_rate_limited(SLOT_LOST)
    assert not task.is_rate_limited(THROTTLED)

    assert task.is_slot_lost(SLOT_LOST)
    assert not task.is_slot_lost(RATE_LIMIT)   # the call never reached the worker


def test_reserve_queues_through_the_rate_limit(monkeypatch):
    """Rate-limited reserves keep retrying past the reserve timeout instead of raising."""
    attempts = []

    class Resp:
        slot_id = "slot-1"
        worker_addr = "10.0.0.1:9900"

    class Stub:
        def __init__(self, channel):
            pass

        def ReserveWorkerSlot(self, req, timeout=None):
            attempts.append(1)
            if len(attempts) < 5:
                raise RATE_LIMIT
            return Resp()

    monkeypatch.setitem(task._COORDINATOR_STUBS, task.CLUSTER_BLOCK, (Stub, lambda task_id: None))
    monkeypatch.setattr(task.connection, "coordinator_channel", lambda: None)
    monkeypatch.setattr(task.time, "sleep", lambda _s: None)

    # timeout=0 would raise at once for a non-transient error; a queued one ignores it
    got = task.reserve_worker_slot("t-1", timeout=0.0, retry_interval=0)
    assert got.slot_id == "slot-1"
    assert len(attempts) == 5


def test_reserve_still_raises_on_a_real_failed_precondition(monkeypatch):
    class Stub:
        def __init__(self, channel):
            pass

        def ReserveWorkerSlot(self, req, timeout=None):
            raise SLOT_LOST

    monkeypatch.setitem(task._COORDINATOR_STUBS, task.CLUSTER_BLOCK, (Stub, lambda task_id: None))
    monkeypatch.setattr(task.connection, "coordinator_channel", lambda: None)
    monkeypatch.setattr(task.time, "sleep", lambda _s: None)

    try:
        task.reserve_worker_slot("t-2", timeout=0.0, retry_interval=0)
    except grpc.RpcError as e:
        assert e is SLOT_LOST
    else:
        raise AssertionError("a non-rate-limit FAILED_PRECONDITION must still raise")


# ---------- the waiting notice: which stream, and what it says about concurrency ----------

class FakeGate:
    """A SlotGate as far as the notice is concerned (counters + describe())."""

    def __init__(self, waiting=120, reserving=8, running=31):
        self.n_waiting, self.n_reserving, self.n_running = waiting, reserving, running

    def describe(self):
        return (f"{self.n_waiting} waiting to reserve, {self.n_reserving} reserving, "
                f"{self.n_running} submitted and running")


def _notice(monkeypatch, detail, gate=None, cluster="bundle"):
    """Force one notice out of _maybe_warn_waiting and return (stream, message)."""
    said = []
    monkeypatch.setattr(task, "print",
                        lambda msg, file=None, **kw: said.append((file, msg)), raising=False)
    task._reserve_warn_state.clear()
    task._maybe_warn_waiting(cluster, 120.0, first=1, detail=detail, gate=gate)
    task._reserve_warn_state.clear()
    assert len(said) == 1
    return said[0]


def test_account_throttle_notice_is_info_not_error(monkeypatch):
    """The notebook front end colours by stream (stderr = red = error). This line says the run is
    fine and the rate window clears by itself, so it must not be printed red."""
    stream, msg = _notice(monkeypatch, THROTTLED.details(), gate=FakeGate())
    assert stream is sys.stdout
    assert "your account is being rate-limited" in msg


def test_the_other_waiting_notices_stay_on_stderr(monkeypatch):
    for detail in [RATE_LIMIT.details(),      # proxy pacing this instance
                   "coordinator says no",     # anything else it answered with
                   ""]:                       # no answer at all -> plain queueing
        stream, _msg = _notice(monkeypatch, detail, gate=FakeGate())
        assert stream is sys.stderr, detail


def test_the_notice_leads_with_the_total_in_flight(monkeypatch):
    """"run fewer things at once" is only actionable next to the number it asks you to lower."""
    _stream, msg = _notice(monkeypatch, THROTTLED.details(), gate=FakeGate(120, 8, 31))
    assert "159 in flight (120 waiting to reserve, 8 reserving, 31 submitted and running)" in msg


def test_the_notice_survives_a_gate_that_cannot_answer(monkeypatch):
    """A gate-less caller (the serial per-block path) simply gets no count -- never a crash."""
    _stream, msg = _notice(monkeypatch, THROTTLED.details(), gate=None)
    assert "in flight" not in msg

    class Broken(FakeGate):
        def describe(self):
            raise RuntimeError("boom")

    _stream, msg = _notice(monkeypatch, THROTTLED.details(), gate=Broken())
    assert "in flight" not in msg
    assert "your account is being rate-limited" in msg
