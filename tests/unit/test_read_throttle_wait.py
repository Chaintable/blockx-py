"""A rate-limited read is waited out by the wrapper, not thrown at the user.

The pipeline's reads (scan block triples, read `_height`, ask for a consensus height) go through
`_retry_read`. Being rate-limited there is an allowance that refills on its own, so it gets minutes
of patience instead of the 3 attempts / 7 seconds a backend blip gets -- otherwise catch-up's very
first scan takes the whole process down (prod instance 01a0cbd6, 2026-09-23).

Local only (test files are not committed in this repo).
"""
import sys

import grpc
import pytest

from blockx import _pipeline


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


THROTTLED = FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED,
                         "throttled for read operation on service blockdb_scan")
PACED = FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded")
BLIP = FakeRpcError(grpc.StatusCode.UNAVAILABLE, "dial tcp 172.24.0.1:8080 i/o timeout")
PERMANENT = FakeRpcError(grpc.StatusCode.NOT_FOUND, "block table not found")
SLOT_LOST = FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "slot not in ALLOCATED state")


@pytest.fixture
def slept(monkeypatch):
    """Take the wall clock out of it: record the naps, advance a fake monotonic clock by them."""
    naps = []
    now = [1000.0]

    def _sleep(s):
        naps.append(s)
        now[0] += s

    monkeypatch.setattr(_pipeline.time, "sleep", _sleep)
    monkeypatch.setattr(_pipeline.time, "monotonic", lambda: now[0])
    return naps


def _failing(err, times):
    """A call that raises `err` the first `times` times and then answers."""
    calls = []

    def call():
        calls.append(1)
        if len(calls) <= times:
            raise err
        return "ok"

    call.calls = calls
    return call


# ---------- the account's rate window ----------

def test_waits_out_the_account_window_past_the_blip_budget(slept):
    """Four attempts is all a blip gets; a rate window must not be cut off there."""
    call = _failing(THROTTLED, 20)
    assert _pipeline._retry_read("scan [1, 300] of chain.block.op", call) == "ok"
    assert len(call.calls) == 21


def test_the_window_wait_backs_off_and_caps(slept):
    _pipeline._retry_read("scan", _failing(THROTTLED, 8))
    assert slept[:4] == [_pipeline.READ_THROTTLE_BASE_S, 4, 8, 16]
    assert max(slept) <= _pipeline.READ_THROTTLE_MAX_S


def test_the_proxy_rate_limit_is_waited_out_too(slept):
    call = _failing(PACED, 10)
    assert _pipeline._retry_read("read _height", call) == "ok"
    assert len(call.calls) == 11


def test_a_window_that_outlives_the_budget_is_reported(monkeypatch, slept):
    """Patience is not a hang: past the budget the original error comes back untouched."""
    monkeypatch.setattr(_pipeline, "READ_THROTTLE_WAIT_S", 120.0)
    call = _failing(THROTTLED, 10_000)
    with pytest.raises(grpc.RpcError) as got:
        _pipeline._retry_read("scan", call)
    assert got.value is THROTTLED
    assert sum(slept) <= 120.0    # and it never sleeps past the budget


def test_zero_budget_means_wait_forever(monkeypatch, slept):
    monkeypatch.setattr(_pipeline, "READ_THROTTLE_WAIT_S", 0.0)
    call = _failing(THROTTLED, 500)
    assert _pipeline._retry_read("scan", call) == "ok"
    assert len(call.calls) == 501


def test_waiting_does_not_spend_the_blip_attempts(slept):
    """A window followed by real trouble still gets the full 3 blip retries, not 0."""
    errors = [THROTTLED] * 6 + [BLIP] * 3
    calls = []

    def call():
        calls.append(1)
        if calls.__len__() <= len(errors):
            raise errors[len(calls) - 1]
        return "ok"

    assert _pipeline._retry_read("scan", call) == "ok"
    assert len(calls) == 10


# ---------- everything else is unchanged ----------

def test_a_blip_still_gives_up_after_three_retries(slept):
    call = _failing(BLIP, 10)
    with pytest.raises(grpc.RpcError):
        _pipeline._retry_read("scan", call)
    assert len(call.calls) == _pipeline.READ_RETRY + 1
    assert slept == [1, 2, 4]


def test_a_permanent_error_still_raises_at_once(slept):
    call = _failing(PERMANENT, 10)
    with pytest.raises(grpc.RpcError):
        _pipeline._retry_read("query the block table meta", call)
    assert len(call.calls) == 1
    assert slept == []


def test_a_dead_slot_is_not_mistaken_for_the_proxy_limiter(slept):
    """Both are FAILED_PRECONDITION; only the rate limit is a wait."""
    call = _failing(SLOT_LOST, 10)
    with pytest.raises(grpc.RpcError):
        _pipeline._retry_read("read", call)
    assert len(call.calls) == 1


def test_opting_out_keeps_a_status_read_cheap(slept):
    """The idle self-check must not block the realtime loop for minutes."""
    call = _failing(THROTTLED, 10)
    with pytest.raises(grpc.RpcError):
        _pipeline._retry_read("read the consensus height", call, wait_out_throttle=False)
    assert len(call.calls) == _pipeline.READ_RETRY + 1   # retried as a blip, then reported


def test_the_idle_self_check_opts_out(monkeypatch):
    """_idle_status is the caller that asks for it."""
    seen = {}

    def _heights(names, *, wait_out_throttle=True):
        seen["wait_out_throttle"] = wait_out_throttle
        return {"chain.block.op": 1}

    monkeypatch.setattr(_pipeline, "_upstream_heights", _heights)
    pipe = _pipeline.Pipeline.__new__(_pipeline.Pipeline)
    monkeypatch.setattr(type(pipe), "_upstream_names", lambda self: ["chain.block.op"],
                        raising=False)
    pipe._idle_status(180)
    assert seen["wait_out_throttle"] is False


# ---------- the call site that actually died in prod ----------

def test_catch_ups_first_scan_survives_the_window(monkeypatch, slept):
    """`_fetch_block_triples` is where instance 01a0cbd6 died 9s into its run."""
    attempts = []

    class FakeTable:
        def __init__(self, name):
            self.name = name

        def scan(self, sql):
            attempts.append(sql)
            if len(attempts) <= 4:
                raise THROTTLED
            return [{"block_id": "0xabc", "block_height": 157221610,
                     "block_timestamp": "2026-09-23T01:17:00Z"}]

    monkeypatch.setitem(sys.modules, "blockdb",
                        type(sys)("blockdb"))   # the lazy `from blockdb import NormalTable`
    sys.modules["blockdb"].NormalTable = FakeTable
    monkeypatch.setitem(_pipeline._chain_block_table_cache, "op", "chain.block.op")

    triples = _pipeline._fetch_block_triples("op", 157221610, 157221909)
    assert [t["height"] for t in triples] == [157221610]
    assert len(attempts) == 5


# ---------- the notice ----------

def test_the_notice_is_info_not_an_error(monkeypatch, slept):
    """The front end colours by stream: a line saying "nothing is broken" cannot be red."""
    said = []
    monkeypatch.setattr("builtins.print",
                        lambda msg, *a, **kw: said.append((kw.get("file", sys.stdout), msg)))
    _pipeline._retry_read("scan [1, 300] of chain.block.op", _failing(THROTTLED, 3))
    stream, msg = said[0]
    assert stream is sys.stdout
    assert "not a broken run" in msg
    assert "throttled for read operation on service blockdb_scan" in msg
    assert "scan [1, 300] of chain.block.op" in msg


def test_the_notice_is_printed_once_a_minute_not_once_a_retry(monkeypatch, slept):
    said = []
    monkeypatch.setattr("builtins.print", lambda msg, *a, **kw: said.append(msg))
    _pipeline._retry_read("scan", _failing(THROTTLED, 8))   # 8 rejections, ~124s of waiting
    assert 1 < len(said) < 8


def test_the_proxy_notice_says_what_actually_happened(monkeypatch, slept):
    said = []
    monkeypatch.setattr("builtins.print", lambda msg, *a, **kw: said.append(msg))
    _pipeline._retry_read("read _height", _failing(PACED, 1))
    assert "pacing this instance" in said[0]
    assert "nothing was lost" in said[0]


def test_default_has_no_cap(monkeypatch):
    """No budget by default: a long rate window must not kill a pipeline (prod 01a0e740)."""
    import importlib
    monkeypatch.delenv("BLOCKX_READ_THROTTLE_WAIT_S", raising=False)
    assert importlib.reload(_pipeline).READ_THROTTLE_WAIT_S == 0
