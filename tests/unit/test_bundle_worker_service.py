"""Local tests for the bundleworker.v1 split + the SubmitTask throttle/slot-loss retries.

Runs a fake gRPC server on a UDS socket (PROXY_SOCKET_PATH points at it) with a *generic*
handler, so what gets asserted is the actual wire method path the SDK dialed -- exactly the
thing blockx v1.0.34 now routes on.

    python -m pytest test/test_bundle_worker_service.py -q

Not committed (repo convention: tests stay local).
"""

import asyncio
import os
import tempfile
import threading

import grpc
import pytest

import blockx._grpc_client as _gc  # noqa: F401  # injects the pb2 path
import blockx_pb2
import bundle_coordinator_pb2
import coordinator_pb2


# ---------- fake proxy ----------

class FakeProxy(grpc.GenericRpcHandler):
    """Answers every BlockX method the SDK can dial, recording full method paths.

    submit_statuses: gRPC status codes to fail SubmitTask with, one per call, before it starts
    succeeding (e.g. [RESOURCE_EXHAUSTED, RESOURCE_EXHAUSTED] = throttled twice, then OK).
    """

    def __init__(self, submit_statuses=None, worker_addr="worker-1:50051"):
        self.calls = []
        self.submit_statuses = list(submit_statuses or [])
        self.worker_addr = worker_addr
        self.lock = threading.Lock()

    def _record(self, method):
        with self.lock:
            self.calls.append(method)

    def paths(self, suffix):
        return [c for c in self.calls if c.endswith("/" + suffix)]

    def service(self, details):
        method = details.method
        name = method.rsplit("/", 1)[-1]

        if name == "ReserveWorkerSlot":
            is_bundle = method.startswith("/bundlecoordinator.")
            pb = bundle_coordinator_pb2 if is_bundle else coordinator_pb2

            def reserve(req, ctx):
                self._record(method)
                return pb.ReserveWorkerSlotResponse(
                    task_id=req.task_id, worker_addr=self.worker_addr, slot_id="slot-1")

            return grpc.unary_unary_rpc_method_handler(
                reserve,
                request_deserializer=pb.ReserveWorkerSlotRequest.FromString,
                response_serializer=pb.ReserveWorkerSlotResponse.SerializeToString)

        if name == "SubmitTask":
            def submit(req, ctx):
                self._record(method)
                with self.lock:
                    status = self.submit_statuses.pop(0) if self.submit_statuses else None
                if status is not None:
                    ctx.abort(status, "injected %s" % status)
                return blockx_pb2.SubmitTaskResponse(state="ACCEPTED")

            return grpc.unary_unary_rpc_method_handler(
                submit,
                request_deserializer=blockx_pb2.SubmitTaskRequest.FromString,
                response_serializer=blockx_pb2.SubmitTaskResponse.SerializeToString)

        if name == "WatchTasks":
            def watch(req, ctx):
                self._record(method)
                for task_id in req.task_ids:
                    yield blockx_pb2.TaskUpdate(task_id=task_id, state="SUCCEEDED",
                                                is_terminal=True)

            return grpc.unary_stream_rpc_method_handler(
                watch,
                request_deserializer=blockx_pb2.WatchTasksRequest.FromString,
                response_serializer=blockx_pb2.TaskUpdate.SerializeToString)

        if name == "GetTaskResult":
            def result(req, ctx):
                self._record(method)
                return blockx_pb2.GetTaskResultResponse(task_id=req.task_id, state="SUCCEEDED")

            return grpc.unary_unary_rpc_method_handler(
                result,
                request_deserializer=blockx_pb2.GetTaskResultRequest.FromString,
                response_serializer=blockx_pb2.GetTaskResultResponse.SerializeToString)

        return None


@pytest.fixture
def proxy(monkeypatch):
    def _start(submit_statuses=None):
        handler = FakeProxy(submit_statuses)
        server = grpc.server(__import__("concurrent.futures", fromlist=["x"]).ThreadPoolExecutor(4))
        server.add_generic_rpc_handlers((handler,))
        sock = os.path.join(tempfile.mkdtemp(), "proxy.sock")
        server.add_insecure_port("unix:%s" % sock)
        server.start()
        monkeypatch.setenv("PROXY_SOCKET_PATH", sock)
        started.append(server)
        return handler

    started = []
    yield _start
    for s in started:
        s.stop(None)


def _task_input(task_id="t-1"):
    return blockx_pb2.TaskInput(
        task_id=task_id,
        function_call_config=blockx_pb2.FunctionCallConfig(type="inputs", config=b"{}"),
        result_handler=blockx_pb2.ResultHandler(type="returnValue", config=b"{}"),
    )


def _fresh_task_module():
    """connection.py memoizes channels per target, so each test needs a clean import."""
    import importlib
    import sys
    for name in ("blockx._grpc_client.blockx.task",
                 "blockx._grpc_client.blockx.task_async",
                 "blockx._grpc_client.connection"):
        sys.modules.pop(name, None)
    conn = importlib.import_module("blockx._grpc_client.connection")
    task = importlib.import_module("blockx._grpc_client.blockx.task")
    task_async = importlib.import_module("blockx._grpc_client.blockx.task_async")
    return conn, task, task_async


# ---------- service identity ----------

def test_bundle_cluster_dials_bundleworker_service(proxy):
    handler = proxy()
    _, task, _ = _fresh_task_module()

    resp = task.submit_and_wait(_task_input(), cluster=task.CLUSTER_BUNDLE)

    assert resp.state == "SUCCEEDED"
    assert handler.paths("ReserveWorkerSlot") == [
        "/bundlecoordinator.v1.BundleCoordinatorService/ReserveWorkerSlot"]
    assert handler.paths("SubmitTask") == [
        "/bundleworker.v1.BundleWorkerService/SubmitTask"]
    assert handler.paths("WatchTasks") == [
        "/bundleworker.v1.BundleWorkerService/WatchTasks"]


def test_block_cluster_still_dials_worker_service(proxy):
    handler = proxy()
    _, task, _ = _fresh_task_module()

    task.submit_and_wait(_task_input(), cluster=task.CLUSTER_BLOCK)

    assert handler.paths("ReserveWorkerSlot") == [
        "/coordinator.v1.CoordinatorService/ReserveWorkerSlot"]
    assert handler.paths("SubmitTask") == ["/worker.v1.WorkerService/SubmitTask"]
    assert handler.paths("WatchTasks") == ["/worker.v1.WorkerService/WatchTasks"]


def test_unknown_cluster_rejected(proxy):
    proxy()
    _, task, _ = _fresh_task_module()
    with pytest.raises(ValueError, match="unknown cluster"):
        task.submit_task(_task_input(), "slot-1", cluster="nope")


def test_async_bundle_cluster_dials_bundleworker_service(proxy):
    asyncio.run(_test_async_bundle_cluster_dials_bundleworker_service(proxy))


async def _test_async_bundle_cluster_dials_bundleworker_service(proxy):
    handler = proxy()
    _, _, task_async = _fresh_task_module()

    resp = await task_async.submit_and_wait(_task_input(), cluster="bundle")

    assert resp.state == "SUCCEEDED"
    assert handler.paths("SubmitTask") == [
        "/bundleworker.v1.BundleWorkerService/SubmitTask"]
    assert handler.paths("WatchTasks") == [
        "/bundleworker.v1.BundleWorkerService/WatchTasks"]


# ---------- throttle / slot-loss retries ----------

def test_submit_retries_while_throttled(proxy):
    handler = proxy([grpc.StatusCode.RESOURCE_EXHAUSTED] * 2)
    _, task, _ = _fresh_task_module()
    task.SUBMIT_RETRY_INTERVAL_S = 0.01

    resp = task.submit_and_wait(_task_input(), cluster="bundle")

    assert resp.state == "SUCCEEDED"
    assert len(handler.paths("SubmitTask")) == 3          # 2 throttled + 1 accepted
    assert len(handler.paths("ReserveWorkerSlot")) == 1   # the slot was held throughout


def test_submit_gives_up_when_throttle_budget_runs_out(proxy):
    handler = proxy([grpc.StatusCode.RESOURCE_EXHAUSTED] * 50)
    _, task, _ = _fresh_task_module()

    with pytest.raises(grpc.RpcError) as e:
        task.submit_task(_task_input(), "slot-1", cluster="bundle", throttle_budget=0.05)
    assert e.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert len(handler.paths("SubmitTask")) >= 1


def test_dead_slot_is_re_reserved(proxy):
    handler = proxy([grpc.StatusCode.FAILED_PRECONDITION])
    _, task, _ = _fresh_task_module()

    resp = task.submit_and_wait(_task_input(), cluster="bundle")

    assert resp.state == "SUCCEEDED"
    assert len(handler.paths("ReserveWorkerSlot")) == 2   # took a fresh slot
    assert len(handler.paths("SubmitTask")) == 2


def test_dead_slot_gives_up_after_the_last_round(proxy):
    handler = proxy([grpc.StatusCode.FAILED_PRECONDITION] * 10)
    _, task, _ = _fresh_task_module()

    with pytest.raises(grpc.RpcError) as e:
        task.submit_and_wait(_task_input(), cluster="bundle")
    assert e.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert len(handler.paths("ReserveWorkerSlot")) == task.SUBMIT_SLOT_ROUNDS


def test_async_submit_retries_while_throttled(proxy):
    asyncio.run(_test_async_submit_retries_while_throttled(proxy))


async def _test_async_submit_retries_while_throttled(proxy):
    handler = proxy([grpc.StatusCode.RESOURCE_EXHAUSTED] * 2)
    _, task, task_async = _fresh_task_module()
    task_async.SUBMIT_RETRY_INTERVAL_S = 0.01

    resp = await task_async.submit_and_wait(_task_input(), cluster="bundle")

    assert resp.state == "SUCCEEDED"
    assert len(handler.paths("SubmitTask")) == 3
    assert len(handler.paths("ReserveWorkerSlot")) == 1


def test_async_dead_slot_is_re_reserved(proxy):
    asyncio.run(_test_async_dead_slot_is_re_reserved(proxy))


async def _test_async_dead_slot_is_re_reserved(proxy):
    handler = proxy([grpc.StatusCode.FAILED_PRECONDITION])
    _, _, task_async = _fresh_task_module()

    resp = await task_async.submit_and_wait(_task_input(), cluster="bundle")

    assert resp.state == "SUCCEEDED"
    assert len(handler.paths("ReserveWorkerSlot")) == 2
    assert len(handler.paths("SubmitTask")) == 2


def test_async_dead_slot_surfaces_the_original_error(proxy):
    asyncio.run(_test_async_dead_slot_surfaces_the_original_error(proxy))


async def _test_async_dead_slot_surfaces_the_original_error(proxy):
    handler = proxy([grpc.StatusCode.FAILED_PRECONDITION] * 10)
    _, task, task_async = _fresh_task_module()

    with pytest.raises(grpc.RpcError) as e:
        await task_async.submit_and_wait(_task_input(), cluster="bundle")
    assert e.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert len(handler.paths("ReserveWorkerSlot")) == task.SUBMIT_SLOT_ROUNDS
