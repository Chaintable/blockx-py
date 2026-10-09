"""A submit whose RPC gives up names the call, cluster and target, says why, and keeps its status.
Backfills record such failures as RPC:<STATUS> with a one-line message."""

import asyncio
import sys
from pathlib import Path

import grpc
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import BlockCallConfig, BlockTableWriteHandler, TaskBuilder
from blockx import _backfill as B
from blockx._errors import BlockxRpcError, failure_of
from blockx._grpc_client import blockx as client


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details

    def __str__(self):  # grpc's own repr is several lines; the wrapper must not pass it on
        return f"<FakeRpcError\n\tstatus = {self._code}\n\tdetails = \"{self._details}\"\n>"


SLOT_LOST = FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "slot not in ALLOCATED state")


def task():
    cfg = BlockCallConfig(sources=[{"table_id": "chain.block.eth", "func_id": "f1"}],
                          block_id="0xabc")
    return TaskBuilder.build(cfg, BlockTableWriteHandler(target="demo.out"))


def failing(monkeypatch, err):
    def submit_and_wait(*args, **kwargs):
        raise err

    async def submit_and_wait_async(*args, **kwargs):
        raise err
    monkeypatch.setattr(client, "submit_and_wait", submit_and_wait)
    monkeypatch.setattr(client, "submit_and_wait_async", submit_and_wait_async)


def test_submit_names_the_call_and_says_why(monkeypatch):
    failing(monkeypatch, SLOT_LOST)

    with pytest.raises(BlockxRpcError) as info:
        task().submit()

    msg = str(info.value)
    assert msg.startswith("Task.submit (cluster=block, target=demo.out) failed: the reserved slot "
                          "was gone by the time the task was submitted, 3 times in a row")
    assert msg.endswith("[FAILED_PRECONDITION: slot not in ALLOCATED state]")
    assert "\n" not in msg


def test_status_is_unchanged_for_callers_that_match_on_it(monkeypatch):
    failing(monkeypatch, SLOT_LOST)

    with pytest.raises(grpc.RpcError) as info:
        task().submit()

    err = info.value
    assert err.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert err.details() == "slot not in ALLOCATED state"
    assert err.__cause__ is SLOT_LOST


def test_submit_async_is_explained_too(monkeypatch):
    failing(monkeypatch, FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, "no executable slot"))

    with pytest.raises(BlockxRpcError) as info:
        asyncio.run(task().submit_async())

    assert str(info.value).startswith("Task.submit_async (cluster=block, target=demo.out) failed: "
                                      "a slot was reserved, but the worker had no free executor")


def test_an_explicit_cluster_is_named(monkeypatch):
    failing(monkeypatch, FakeRpcError(grpc.StatusCode.UNAVAILABLE, "connection refused"))

    with pytest.raises(BlockxRpcError, match=r"^Task.submit \(cluster=bundle, target=demo.out\)"):
        task().submit(cluster="bundle")


def test_unknown_statuses_only_gain_the_prefix(monkeypatch):
    failing(monkeypatch, FakeRpcError(grpc.StatusCode.INTERNAL, "boom"))

    with pytest.raises(BlockxRpcError) as info:
        task().submit()

    assert str(info.value) == ("Task.submit (cluster=block, target=demo.out) failed: "
                               "INTERNAL: boom")


def test_non_rpc_errors_pass_through(monkeypatch):
    failing(monkeypatch, TimeoutError("client gave up"))

    with pytest.raises(TimeoutError, match="^client gave up$"):
        task().submit()


# ---------------------------------------------------------------- how backfills record it

def test_failure_of():
    assert failure_of(SLOT_LOST)[0] == "RPC:FAILED_PRECONDITION"
    assert "\n" not in failure_of(SLOT_LOST)[1]
    assert failure_of(ValueError("bad")) == ("EXC:ValueError", "bad")


def test_backfill_groups_rpc_failures_by_status(monkeypatch):
    calls = []

    class _Task:
        async def submit_async(self, timeout=None, gate=None):
            calls.append(1)
            raise BlockxRpcError("Task.submit_async (...) failed: x [UNAVAILABLE: down]",
                                 FakeRpcError(grpc.StatusCode.UNAVAILABLE, "down"),
                                 "x [UNAVAILABLE: down]")

    class _Cfg:
        def for_bundle(self, n):
            return self

    class _Handler:
        target = "demo.out"

        def to_proto_type(self):
            return "BlockTableWriteHandler"

    monkeypatch.setattr(B.TaskBuilder, "build", staticmethod(lambda call_config=None, handler=None: _Task()))
    monkeypatch.setattr(B, "_check_handler", lambda h: None)
    monkeypatch.setattr(B, "_check_concurrency", lambda c: 4)

    summary = B.run_bundle_ids([1, 2], _Cfg(), _Handler(), retry=0)

    assert dict(summary.failure_codes) == {"RPC:UNAVAILABLE": 2}
    assert summary.failure_details[0].message == "x [UNAVAILABLE: down]"
