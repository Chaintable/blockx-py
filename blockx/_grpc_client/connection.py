"""gRPC channel factory.

Every service goes over UDS through the notebook execution engine's proxy (PROXY_SOCKET_PATH
must be set). Path: sdk --UDS--> proxy --TCP--> blockx (coordinator / worker / sync-invoker).
Direct ELB or intranet endpoints are no longer supported; the explicit addr argument is for
debugging only.
"""

import asyncio
import logging
import os
import random
import time
from functools import lru_cache

import grpc
from grpc import aio as grpc_aio

_LOG = logging.getLogger(__name__)

# The gRPC default max_receive_message_length is 4MB, which callList x wide rows and
# handler_result easily exceed. Raised to 64MB across the board.
_MAX_MSG_BYTES = 64 * 1024 * 1024
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", _MAX_MSG_BYTES),
    ("grpc.max_send_message_length", _MAX_MSG_BYTES),
]

# x-instance-id: the frontend notebook run instance writes its own id into the INSTANCE_ID env
# var, and the SDK forwards it to blockx (coordinator + worker) on every RPC. When unavailable
# it falls back to notebook-unknown.
_INSTANCE_ID_ENV = "INSTANCE_ID"
_INSTANCE_ID_HEADER = "x-instance-id"
_INSTANCE_ID_DEFAULT = "notebook-unknown"


def _instance_id() -> str:
    return os.environ.get(_INSTANCE_ID_ENV) or _INSTANCE_ID_DEFAULT


# x-blockx-worker-addr: the in-cluster address of the worker pod holding the slot returned by
# coordinator.ReserveWorkerSlot. With the proxy in place, worker RPCs (SubmitTask/GetTaskResult/
# WatchTasks) all hit the proxy's single socket and lose the target pod, yet these RPCs' slots
# are pod-local -- hitting another pod raises FAILED_PRECONDITION "slot not in ALLOCATED state".
# The SDK forwards slot.worker_addr in this header so the proxy can route to the pod that
# actually owns the slot (see submit_and_wait in blockx/task.py).
_WORKER_ROUTE_HEADER = "x-blockx-worker-addr"


def worker_route_metadata(slot_worker_addr):
    """Build the gRPC metadata that routes a worker RPC to the pod holding the slot (the proxy
    routes on this header).

    An empty slot_worker_addr returns [] (nothing to route on).
    """
    return [(_WORKER_ROUTE_HEADER, slot_worker_addr)] if slot_worker_addr else []


class _ClientCallDetails(grpc.ClientCallDetails):
    def __init__(self, method, timeout, metadata, credentials, wait_for_ready):
        self.method = method
        self.timeout = timeout
        self.metadata = metadata
        self.credentials = credentials
        self.wait_for_ready = wait_for_ready


def _augment(client_call_details) -> "_ClientCallDetails":
    """Append x-instance-id to the metadata (the env var is read per RPC, so setting it midway
    through a notebook still takes effect)."""
    metadata = list(client_call_details.metadata or [])
    metadata.append((_INSTANCE_ID_HEADER, _instance_id()))
    return _ClientCallDetails(
        client_call_details.method,
        client_call_details.timeout,
        metadata,
        client_call_details.credentials,
        getattr(client_call_details, "wait_for_ready", None),
    )


class _InstanceIdInterceptor(grpc.UnaryUnaryClientInterceptor,
                             grpc.UnaryStreamClientInterceptor):
    def intercept_unary_unary(self, continuation, client_call_details, request):
        return continuation(_augment(client_call_details), request)

    def intercept_unary_stream(self, continuation, client_call_details, request):
        return continuation(_augment(client_call_details), request)


_INSTANCE_ID_INTERCEPTOR = _InstanceIdInterceptor()

# ---- transport-level retries ------------------------------------------------
_RETRYABLE_STATUS = (grpc.StatusCode.UNAVAILABLE,)
_RETRY_MAX_ATTEMPTS = max(1, int(os.environ.get("BLOCKX_GRPC_MAX_RETRY", "3")))
_RETRY_INITIAL_BACKOFF = 0.2
_RETRY_MAX_BACKOFF = 5.0
_RETRY_MULTIPLIER = 2.0


def _retry_backoff(attempt: int) -> float:
    ceiling = min(_RETRY_MAX_BACKOFF,
                  _RETRY_INITIAL_BACKOFF * (_RETRY_MULTIPLIER ** attempt))
    return random.uniform(0.0, ceiling)


class _RetryInterceptor(grpc.UnaryUnaryClientInterceptor):
    def intercept_unary_unary(self, continuation, client_call_details, request):
        # A transport failure can follow partial execution of an entire batch.
        if client_call_details.method == "/syncinvoker.v1.SyncInvokerService/InvokeMany":
            return continuation(client_call_details, request)
        response = None
        for attempt in range(_RETRY_MAX_ATTEMPTS):
            response = continuation(client_call_details, request)
            if not isinstance(response, grpc.RpcError):
                return response
            if (response.code() not in _RETRYABLE_STATUS
                    or attempt == _RETRY_MAX_ATTEMPTS - 1):
                return response
            backoff = _retry_backoff(attempt)
            _LOG.warning(
                "gRPC %s attempt %d/%d failed (%s), retrying in %.2fs: %s",
                getattr(client_call_details, "method", "?"),
                attempt + 1, _RETRY_MAX_ATTEMPTS, response.code().name,
                backoff, response.details(),
            )
            time.sleep(backoff)
        return response


_RETRY_INTERCEPTOR = _RetryInterceptor()
_INTERCEPTORS = (_RETRY_INTERCEPTOR, _INSTANCE_ID_INTERCEPTOR)


@lru_cache(maxsize=None)
def _intercepted_channel(addr: str) -> "grpc.Channel":
    """Cache and reuse the gRPC channel per address (interceptor chain included).

    Keyed by address only, so coordinator / worker / sync_invoker all share **one** channel to the
    proxy socket. That is deliberate: the proxy routes by method path, and every service uses the
    same interceptors. If a service ever needs its own interceptors, key this by (service, addr).
    """
    return grpc.intercept_channel(
        grpc.insecure_channel(addr, options=_CHANNEL_OPTIONS), *_INTERCEPTORS
    )


# ─── UDS proxy ───────────────────────────────────────────────────────────────
# Legacy direct endpoints (no longer used in code; the proxy's full configuration lives in the
# emulator repo's proxy.Dockerfile ENV):
#   prod coordinator:   blockx-coordinator-20ab999670379bc0.elb.ap-northeast-1.amazonaws.com:80
#   prod worker ELB:    blockx-worker-11c6960bd596e55d.elb.ap-northeast-1.amazonaws.com:80
#   prod sync-invoker:  chaintables-blockx-syncinvoker-259e2be94eec2981.elb.ap-northeast-1.amazonaws.com:9900
# The dev ELBs (coordinator / worker / sync-invoker) are decommissioned and no longer resolve
# in DNS, so they are not listed.
_PROXY_ENV = "PROXY_SOCKET_PATH"

_logged_services: set = set()


def proxy_target() -> "str | None":
    """Return the gRPC UDS target ``unix:<sock>`` when PROXY_SOCKET_PATH is set, else None."""
    sock = os.environ.get(_PROXY_ENV)
    return f"unix:{sock}" if sock else None


# One line per service name, but they all ride the same channel (see _intercepted_channel).
def _log_route(service: str, target: str) -> None:
    if service in _logged_services:
        return
    _logged_services.add(service)
    print(f"[blockx] channel service={service} via=proxy(UDS) target={target}", flush=True)


def _proxy_channel(service: str) -> "grpc.Channel":
    """Return a channel through the UDS proxy; raises when PROXY_SOCKET_PATH is unset."""
    pt = proxy_target()
    if not pt:
        raise RuntimeError(
            "PROXY_SOCKET_PATH not set; blockx only supports proxy connections. "
            "Set PROXY_SOCKET_PATH to the proxy Unix socket path."
        )
    _log_route(service, pt)
    return _intercepted_channel(pt)


def coordinator_channel() -> "grpc.Channel":
    return _proxy_channel("coord")


def worker_channel() -> "grpc.Channel":
    return _proxy_channel("worker")


# --- asyncio channels (grpc.aio) ---------------------------------------------
# The backfill submit path runs on a single-threaded event loop (see blockx/_async_engine.py):
# an in-flight task occupies a coroutine rather than a thread, so concurrency no longer hits the
# container's thread/pid budget. These are the parallel channels for it, behaving exactly like
# the synchronous ones above (same UDS, same message limits, same x-instance-id and UNAVAILABLE
# retries).
#
# Two things differ from the sync version, both hard requirements of grpc.aio:
#   1. an aio channel is bound to the event loop that created it, so the cache key includes the
#      loop (a plain per-address lru_cache like the sync version would hand back a dead channel
#      on another loop);
#   2. the interceptors come from a different base class (async methods), rewritten below.
_AIO_CHANNELS = {}


def _aio_augment(ccd):
    """Append x-instance-id to the metadata (the aio flavour of _augment)."""
    metadata = grpc_aio.Metadata(*(tuple(ccd.metadata) if ccd.metadata else ()))
    metadata.add(_INSTANCE_ID_HEADER, _instance_id())
    return ccd._replace(metadata=metadata)   # ClientCallDetails is a namedtuple


class _AioInstanceIdInterceptor(grpc_aio.UnaryUnaryClientInterceptor,
                                grpc_aio.UnaryStreamClientInterceptor):
    async def intercept_unary_unary(self, continuation, client_call_details, request):
        return await continuation(_aio_augment(client_call_details), request)

    async def intercept_unary_stream(self, continuation, client_call_details, request):
        return await continuation(_aio_augment(client_call_details), request)


class _AioRetryInterceptor(grpc_aio.UnaryUnaryClientInterceptor):
    """Backoff retries on UNAVAILABLE (the aio flavour of _RetryInterceptor, sharing its
    parameters).

    In aio, continuation returns a call object rather than a result: only awaiting it tells you
    whether it succeeded. An awaited call caches its result/exception, so this awaits it and then
    hands the same call back -- the caller's own await sees the same result (and a failure is
    raised again just the same).
    """

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        call = None
        for attempt in range(_RETRY_MAX_ATTEMPTS):
            call = await continuation(client_call_details, request)
            try:
                await call
                return call
            except grpc_aio.AioRpcError as e:
                if (e.code() not in _RETRYABLE_STATUS
                        or attempt == _RETRY_MAX_ATTEMPTS - 1):
                    return call
                backoff = _retry_backoff(attempt)
                _LOG.warning(
                    "gRPC %s attempt %d/%d failed (%s), retrying in %.2fs: %s",
                    getattr(client_call_details, "method", "?"),
                    attempt + 1, _RETRY_MAX_ATTEMPTS, e.code().name,
                    backoff, e.details(),
                )
                await asyncio.sleep(backoff)
        return call


_AIO_INTERCEPTORS = (_AioRetryInterceptor(), _AioInstanceIdInterceptor())


def _aio_proxy_channel(service: str):
    """An aio channel through the UDS proxy, cached per (event loop, address). Must be called
    from inside the loop."""
    pt = proxy_target()
    if not pt:
        raise RuntimeError(
            "PROXY_SOCKET_PATH not set; blockx only supports proxy connections. "
            "Set PROXY_SOCKET_PATH to the proxy Unix socket path."
        )
    _log_route(f"{service}(aio)", pt)
    key = (id(asyncio.get_running_loop()), pt)
    chan = _AIO_CHANNELS.get(key)
    if chan is None:
        chan = grpc_aio.insecure_channel(
            pt, options=_CHANNEL_OPTIONS, interceptors=list(_AIO_INTERCEPTORS),
        )
        _AIO_CHANNELS[key] = chan
    return chan


def coordinator_channel_async():
    return _aio_proxy_channel("coord")


def worker_channel_async():
    return _aio_proxy_channel("worker")


def sync_invoker_channel() -> "grpc.Channel":
    return _proxy_channel("sync_invoker")


# Old name kept around for mocks and older scripts
def blockx_channel() -> "grpc.Channel":
    return worker_channel()


# --- channel factory override (the executor bridging seam, same as blockdb-py) ---
# Inside the executor no real network is used: at startup set_channel_factory injects a bridging
# channel that routes gRPC calls back into the worker process (the same seam as blockdb-py's
# connection.set_channel_factory). Only the capability services' channel getters
# (localtest_channel and friends) consume this factory; the notebook-facing side
# (coordinator/worker/sync_invoker) always goes through the proxy and is never intercepted.
_channel_factory = None


def set_channel_factory(factory) -> None:
    """Install the channel factory (injected by the executor; pass None to reset).

    ``factory(kind: str)`` returns a channel-like object (implementing at least ``unary_unary``).
    """
    global _channel_factory
    _channel_factory = factory


def localtest_channel():
    """Channel for LocalTestService.

    Inside the executor it is intercepted by the factory (kind is the backend string); the
    service currently lives only inside the worker process with no endpoint of its own, so it
    raises when no factory is installed. Once it is deployed as a real gRPC service, this will
    route through the proxy (_proxy_channel) with no change to the stub or its callers.
    """
    if _channel_factory is not None:
        return _channel_factory("localtestservice")
    raise RuntimeError(
        "LocalTestService has no reachable endpoint outside the BlockX "
        "executor runtime (channel factory not installed)"
    )


def router_channel():
    """Channel for Router.

    Inside the executor it is intercepted by the factory (kind is the backend string); the
    service currently lives only inside the worker process with no endpoint of its own, so it
    raises when no factory is installed. Once it is deployed as a real gRPC service, this will
    route through the proxy (_proxy_channel) with no change to the stub or its callers.
    """
    if _channel_factory is not None:
        return _channel_factory("router")
    raise RuntimeError(
        "Router has no reachable endpoint outside the BlockX "
        "executor runtime (channel factory not installed)"
    )
