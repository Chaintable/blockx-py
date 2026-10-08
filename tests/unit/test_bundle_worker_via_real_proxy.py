"""Integration test: SDK -> the real emulator proxy binary -> a stand-in bundle worker.

The proxy is emulator main @5e7a509 ("feat(proxy): support bundle worker service") hosted by a
tiny harness that stubs only the quota manager and the usage reporter -- ingress registration,
the bundleWorkerServer, throttling and the egress BundleWorkerServiceClient are all the proxy's
own code. The backend is a fake because blockx v1.0.34 (the bundle worker that serves
bundleworker.v1) is not deployed yet; it records the method paths the proxy forwards with.

    BLOCKX_PROXY_HARNESS=/path/to/proxy-harness python -m pytest \
        test/test_bundle_worker_via_real_proxy.py -q

Skipped when the harness binary is not built. Not committed (repo convention: tests stay local).
"""

import os
import socket
import subprocess
import tempfile
import time

import grpc
import pytest

import blockx._grpc_client as _gc  # noqa: F401  # injects the pb2 path

from test_bundle_worker_service import FakeProxy, _fresh_task_module, _task_input

HARNESS = os.environ.get("BLOCKX_PROXY_HARNESS", "")

pytestmark = pytest.mark.skipif(
    not (HARNESS and os.path.exists(HARNESS)),
    reason="set BLOCKX_PROXY_HARNESS to the built emulator proxy harness")


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Stack:
    """fake blockx backend (TCP) + the real proxy (UDS) in front of it."""

    def __init__(self, throttle_first=0):
        from concurrent.futures import ThreadPoolExecutor

        self.port = _free_port()
        self.addr = "127.0.0.1:%d" % self.port
        # The coordinator hands this address back as worker_addr, so the proxy dials the same
        # fake for the worker stage -- which is what makes the forwarded method path observable.
        self.backend_handler = FakeProxy(worker_addr=self.addr)
        self.backend = grpc.server(ThreadPoolExecutor(8))
        self.backend.add_generic_rpc_handlers((self.backend_handler,))
        self.backend.add_insecure_port(self.addr)
        self.backend.start()

        self.sock = os.path.join(tempfile.mkdtemp(), "proxy.sock")
        self.proc = subprocess.Popen(
            [HARNESS, "-socket", self.sock, "-blockx", self.addr,
             "-throttle-first", str(throttle_first)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for _ in range(100):                      # wait for the socket to appear
            if os.path.exists(self.sock):
                break
            if self.proc.poll() is not None:
                raise RuntimeError("harness died: %s" % self.proc.stdout.read())
            time.sleep(0.05)
        else:
            raise RuntimeError("harness did not create %s" % self.sock)

    def stop(self):
        self.proc.terminate()
        try:
            self.log = self.proc.communicate(timeout=10)[0]
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.log = ""
        self.backend.stop(None)


@pytest.fixture
def stack(monkeypatch):
    made = []

    def _start(throttle_first=0):
        s = Stack(throttle_first)
        made.append(s)
        monkeypatch.setenv("PROXY_SOCKET_PATH", s.sock)
        return s

    yield _start
    for s in made:
        s.stop()


def test_bundle_task_survives_the_real_proxy(stack):
    s = stack()
    _, task, _ = _fresh_task_module()

    resp = task.submit_and_wait(_task_input(), cluster="bundle")

    assert resp.state == "SUCCEEDED"
    # What the proxy forwarded to the worker -- the whole point of the v1.0.34 split.
    assert s.backend_handler.paths("ReserveWorkerSlot") == [
        "/bundlecoordinator.v1.BundleCoordinatorService/ReserveWorkerSlot"]
    assert s.backend_handler.paths("SubmitTask") == [
        "/bundleworker.v1.BundleWorkerService/SubmitTask"]
    assert s.backend_handler.paths("WatchTasks") == [
        "/bundleworker.v1.BundleWorkerService/WatchTasks"]


def test_block_task_still_uses_worker_service_through_the_real_proxy(stack):
    s = stack()
    _, task, _ = _fresh_task_module()

    resp = task.submit_and_wait(_task_input(), cluster="block")

    assert resp.state == "SUCCEEDED"
    assert s.backend_handler.paths("SubmitTask") == ["/worker.v1.WorkerService/SubmitTask"]


def test_async_bundle_task_survives_the_real_proxy(stack):
    import asyncio

    s = stack()
    _, _, task_async = _fresh_task_module()

    resp = asyncio.run(task_async.submit_and_wait(_task_input(), cluster="bundle"))

    assert resp.state == "SUCCEEDED"
    assert s.backend_handler.paths("SubmitTask") == [
        "/bundleworker.v1.BundleWorkerService/SubmitTask"]


def test_real_proxy_throttling_is_retried_not_fatal(stack):
    # 3 quota checks get throttled: ReserveWorkerSlot on the bundle coordinator, then the
    # SubmitTask checks. The SDK must ride all of them out instead of failing the task.
    s = stack(throttle_first=3)
    _, task, _ = _fresh_task_module()
    task.SUBMIT_RETRY_INTERVAL_S = 0.05

    resp = task.submit_and_wait(_task_input(), cluster="bundle")

    assert resp.state == "SUCCEEDED"
    assert len(s.backend_handler.paths("ReserveWorkerSlot")) >= 1
    assert len(s.backend_handler.paths("SubmitTask")) >= 1


def test_throttled_submit_reports_resource_exhausted_when_it_never_clears(stack):
    s = stack(throttle_first=10_000)
    _, task, _ = _fresh_task_module()
    task.SUBMIT_RETRY_INTERVAL_S = 0.05

    with pytest.raises(grpc.RpcError) as e:
        task.submit_task(_task_input(), "slot-1", slot_worker_addr=s.addr,
                         cluster="bundle", throttle_budget=0.3)
    assert e.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert "throttled" in (e.value.details() or "")
