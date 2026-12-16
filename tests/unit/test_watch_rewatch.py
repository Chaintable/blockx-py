"""A broken watch stream is watched again instead of being replaced by polling.

The worker stops a running task that has had no WatchTasks stream for its grace period and fails
it WATCH_DISCONNECTED; polling GetTaskResult does not reset that timer. Streams break routinely
(the worker's mTLS port rotates connections at their maximum age), so after a break the client
must open a new watch on the same task.

A fake proxy on a UDS socket plays scripted WatchTasks streams, so the errors the SDK sees are
real gRPC errors coming through real sync and aio channels.
"""

import asyncio
import importlib
import os
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor

import grpc
import pytest

import blockx._grpc_client as _gc  # noqa: F401  # injects the pb2 path
import blockx_pb2
import coordinator_pb2

GOAWAY_DETAILS = ('closing transport due to: connection error: desc = "error reading from '
                  'server: EOF", received prior goaway: code: NO_ERROR, debug data: "max_age"')

RUNNING = ("update", "RUNNING")
SUCCEEDED = ("terminal", "SUCCEEDED")
CLOSE = ("close",)


def abort(code, details=GOAWAY_DETAILS):
    return ("abort", code, details)


BROKEN = [RUNNING, abort(grpc.StatusCode.UNAVAILABLE)]   # healthy stream, then a rotation
REFUSED = [abort(grpc.StatusCode.UNAVAILABLE)]           # never gets as far as the snapshot


class FakeProxy(grpc.GenericRpcHandler):
    """Each WatchTasks call plays the next script from watch_scripts; once they run out, the
    watch reports SUCCEEDED. GetTaskResult always reports SUCCEEDED."""

    def __init__(self, watch_scripts):
        self.watch_scripts = [list(s) for s in watch_scripts]
        self.calls = []
        self.lock = threading.Lock()

    def count(self, name):
        return sum(1 for c in self.calls if c == name)

    def service(self, details):
        name = details.method.rsplit("/", 1)[-1]

        if name == "ReserveWorkerSlot":
            def reserve(req, ctx):
                self.calls.append(name)
                return coordinator_pb2.ReserveWorkerSlotResponse(
                    task_id=req.task_id, worker_addr="worker-1:8443", slot_id="slot-1")

            return grpc.unary_unary_rpc_method_handler(
                reserve,
                request_deserializer=coordinator_pb2.ReserveWorkerSlotRequest.FromString,
                response_serializer=coordinator_pb2.ReserveWorkerSlotResponse.SerializeToString)

        if name == "SubmitTask":
            def submit(req, ctx):
                self.calls.append(name)
                return blockx_pb2.SubmitTaskResponse(state="RUNNING")

            return grpc.unary_unary_rpc_method_handler(
                submit,
                request_deserializer=blockx_pb2.SubmitTaskRequest.FromString,
                response_serializer=blockx_pb2.SubmitTaskResponse.SerializeToString)

        if name == "WatchTasks":
            def watch(req, ctx):
                with self.lock:
                    self.calls.append(name)
                    script = self.watch_scripts.pop(0) if self.watch_scripts else [SUCCEEDED]
                task_id = req.task_ids[0]
                for step in script:
                    if step[0] == "update":
                        yield blockx_pb2.TaskUpdate(task_id=task_id, state=step[1])
                    elif step[0] == "terminal":
                        yield blockx_pb2.TaskUpdate(task_id=task_id, state=step[1],
                                                    is_terminal=True)
                    elif step[0] == "abort":
                        ctx.abort(step[1], step[2])
                    elif step[0] == "close":
                        return

            return grpc.unary_stream_rpc_method_handler(
                watch,
                request_deserializer=blockx_pb2.WatchTasksRequest.FromString,
                response_serializer=blockx_pb2.TaskUpdate.SerializeToString)

        if name == "GetTaskResult":
            def result(req, ctx):
                self.calls.append(name)
                return blockx_pb2.GetTaskResultResponse(task_id=req.task_id, state="SUCCEEDED")

            return grpc.unary_unary_rpc_method_handler(
                result,
                request_deserializer=blockx_pb2.GetTaskResultRequest.FromString,
                response_serializer=blockx_pb2.GetTaskResultResponse.SerializeToString)

        return None


@pytest.fixture
def proxy(monkeypatch):
    started = []

    def _start(watch_scripts):
        handler = FakeProxy(watch_scripts)
        server = grpc.server(ThreadPoolExecutor(4))
        server.add_generic_rpc_handlers((handler,))
        sock = os.path.join(tempfile.mkdtemp(), "proxy.sock")
        server.add_insecure_port("unix:%s" % sock)
        server.start()
        monkeypatch.setenv("PROXY_SOCKET_PATH", sock)
        started.append(server)
        return handler

    yield _start
    for s in started:
        s.stop(None)


@pytest.fixture
def modules(monkeypatch):
    """Fresh task modules (connection.py memoizes channels per target) with near-zero delays."""
    for name in ("blockx._grpc_client.blockx.task",
                 "blockx._grpc_client.blockx.task_async",
                 "blockx._grpc_client.connection"):
        sys.modules.pop(name, None)
    importlib.import_module("blockx._grpc_client.connection")
    task = importlib.import_module("blockx._grpc_client.blockx.task")
    task_async = importlib.import_module("blockx._grpc_client.blockx.task_async")
    fast = tuple(0.001 for _ in task.WATCH_RETRY_DELAYS_S)
    monkeypatch.setattr(task, "WATCH_RETRY_DELAYS_S", fast)
    monkeypatch.setattr(task_async, "WATCH_RETRY_DELAYS_S", fast)
    return task, task_async


def _task_input():
    return blockx_pb2.TaskInput(
        task_id="t-1",
        function_call_config=blockx_pb2.FunctionCallConfig(type="inputs", config=b"{}"),
        result_handler=blockx_pb2.ResultHandler(type="returnValue", config=b"{}"),
    )


# ---------------------------------------------------------------- sync

def test_watch_broken_by_a_connection_rotation_is_watched_again(proxy, modules, capsys):
    """Polling instead would leave the task unwatched, and the worker would kill it."""
    handler = proxy([BROKEN])
    task, _ = modules

    resp = task.submit_and_wait(_task_input())

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == 2
    assert handler.count("GetTaskResult") == 0
    out = capsys.readouterr()
    assert "watching it again" in out.out
    assert "UNAVAILABLE" in out.out and "max_age" in out.out   # the original error is kept
    assert "[task]" not in out.err                             # a recovered break is not an error


def test_stream_that_closes_before_the_task_finishes_is_watched_again(proxy, modules, capsys):
    handler = proxy([[RUNNING, CLOSE]])
    task, _ = modules

    resp = task.submit_and_wait(_task_input())

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == 2
    assert handler.count("GetTaskResult") == 0
    assert "closed before the task finished" in capsys.readouterr().out


def test_a_long_task_survives_more_breaks_than_the_retry_budget(proxy, modules):
    """Each new watch delivered its snapshot, so none of the breaks counts against the budget."""
    task, _ = modules
    breaks = len(task.WATCH_RETRY_DELAYS_S) + 2
    handler = proxy([BROKEN] * breaks)

    resp = task.submit_and_wait(_task_input())

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == breaks + 1
    assert handler.count("GetTaskResult") == 0


def test_a_worker_that_keeps_refusing_the_watch_falls_back_to_polling(proxy, modules, capsys):
    task, _ = modules
    attempts = len(task.WATCH_RETRY_DELAYS_S) + 1
    handler = proxy([REFUSED] * attempts)

    resp = task.submit_and_wait(_task_input())

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == attempts
    assert handler.count("GetTaskResult") == 1
    err = capsys.readouterr().err
    assert "could not watch task t-1 again" in err and "UNAVAILABLE" in err


def test_a_worker_without_watch_support_is_polled_at_once(proxy, modules, capsys):
    handler = proxy([[abort(grpc.StatusCode.UNIMPLEMENTED, "WatchTasks not configured")]])
    task, _ = modules

    resp = task.submit_and_wait(_task_input())

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == 1
    assert handler.count("GetTaskResult") == 1
    assert "[task]" not in capsys.readouterr().out


# ---------------------------------------------------------------- async (the backfill path)

def test_async_watch_broken_by_a_connection_rotation_is_watched_again(proxy, modules, capsys):
    handler = proxy([BROKEN])
    _, task_async = modules

    resp = asyncio.run(task_async.submit_and_wait(_task_input()))

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == 2
    assert handler.count("GetTaskResult") == 0
    out = capsys.readouterr().out
    assert "watching it again" in out and "max_age" in out


def test_async_a_long_task_survives_more_breaks_than_the_retry_budget(proxy, modules):
    task, task_async = modules
    breaks = len(task.WATCH_RETRY_DELAYS_S) + 2
    handler = proxy([BROKEN] * breaks)

    resp = asyncio.run(task_async.submit_and_wait(_task_input()))

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == breaks + 1
    assert handler.count("GetTaskResult") == 0


def test_async_a_worker_that_keeps_refusing_the_watch_falls_back_to_polling(proxy, modules,
                                                                            capsys):
    task, task_async = modules
    attempts = len(task.WATCH_RETRY_DELAYS_S) + 1
    handler = proxy([REFUSED] * attempts)

    resp = asyncio.run(task_async.submit_and_wait(_task_input()))

    assert resp.state == "SUCCEEDED"
    assert handler.count("WatchTasks") == attempts
    assert handler.count("GetTaskResult") == 1
    assert "could not watch task t-1 again" in capsys.readouterr().err


# ---------------------------------------------------------------- budget

def test_the_retries_fit_well_inside_the_workers_grace_period():
    """The worker kills an unwatched task after 120s; the retries must finish long before."""
    from blockx._grpc_client.blockx import task
    assert sum(task.WATCH_RETRY_DELAYS_S) < 60
