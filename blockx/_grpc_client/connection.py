"""gRPC channel 工厂.

所有服务经 UDS 走 notebook 执行引擎的 proxy（PROXY_SOCKET_PATH 必须设置）。
链路：sdk --UDS--> proxy --TCP--> blockx(coordinator / worker / sync-invoker)。
直连 ELB 或内网 endpoint 不再支持；显式传入 addr 参数仅供调试使用。
"""

import logging
import os
import random
import time
from functools import lru_cache

import grpc

_LOG = logging.getLogger(__name__)

# gRPC 默认 max_receive_message_length = 4MB，对 callList × 大行 / handler_result
# 容易超。统一抬到 64MB。
_MAX_MSG_BYTES = 64 * 1024 * 1024
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", _MAX_MSG_BYTES),
    ("grpc.max_send_message_length", _MAX_MSG_BYTES),
]

# x-instance-id：前端 notebook 运行实例把自己的 id 写进环境变量 INSTANCE_ID，
# SDK 每次 RPC 透传给 blockx（coordinator + worker）。拿不到时回退 notebook-unknown。
_INSTANCE_ID_ENV = "INSTANCE_ID"
_INSTANCE_ID_HEADER = "x-instance-id"
_INSTANCE_ID_DEFAULT = "notebook-unknown"


def _instance_id() -> str:
    return os.environ.get(_INSTANCE_ID_ENV) or _INSTANCE_ID_DEFAULT


# x-blockx-worker-addr：coordinator.ReserveWorkerSlot 返回的 slot 所在 worker pod 的集群内网
# 地址。proxy 开启时 worker 的 RPC（SubmitTask/GetTaskResult/WatchTasks）全打到 proxy 的单一
# socket、丢掉了目标 pod 信息，而这些 RPC 的 slot 是 pod-local 的 —— 打到别的 pod 会报
# FAILED_PRECONDITION "slot not in ALLOCATED state"。SDK 把 slot.worker_addr 放进这个 header
# 透传，由 proxy 据此路由到 slot 真正所在的 pod（见 blockx/task.py submit_and_wait）。
_WORKER_ROUTE_HEADER = "x-blockx-worker-addr"


def worker_route_metadata(slot_worker_addr):
    """构造把 worker RPC 路由到 slot 所在 pod 的 gRPC metadata（供 proxy 按 header 路由）。

    slot_worker_addr 为空 → 返回 []（无可路由信息）。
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
    """给 metadata 追加 x-instance-id（每次 RPC 现取环境变量，notebook 中途设值也生效）。"""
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

# ---- 传输层重试 -------------------------------------------------------------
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
                "gRPC %s 第 %d/%d 次失败(%s)，%.2fs 后重试: %s",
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
    """按地址缓存并复用 gRPC channel（含拦截器链）。"""
    return grpc.intercept_channel(
        grpc.insecure_channel(addr, options=_CHANNEL_OPTIONS), *_INTERCEPTORS
    )


# ─── UDS proxy ───────────────────────────────────────────────────────────────
# Legacy direct endpoints (不再用于代码；proxy 的完整配置在 emulator 仓库 proxy.Dockerfile 的 ENV):
#   prod coordinator:   blockx-coordinator-20ab999670379bc0.elb.ap-northeast-1.amazonaws.com:80
#   prod worker ELB:    blockx-worker-11c6960bd596e55d.elb.ap-northeast-1.amazonaws.com:80
#   prod sync-invoker:  chaintables-blockx-syncinvoker-259e2be94eec2981.elb.ap-northeast-1.amazonaws.com:9900
# dev 那套 ELB（coordinator / worker / sync-invoker）已下线、DNS 不再解析，故不再列出。
_PROXY_ENV = "PROXY_SOCKET_PATH"

_logged_services: set = set()


def proxy_target() -> "str | None":
    """设了 PROXY_SOCKET_PATH 时返回 gRPC UDS target ``unix:<sock>``，否则 None。"""
    sock = os.environ.get(_PROXY_ENV)
    return f"unix:{sock}" if sock else None


def _log_route(service: str, target: str) -> None:
    if service in _logged_services:
        return
    _logged_services.add(service)
    print(f"[blockx] channel service={service} via=proxy(UDS) target={target}", flush=True)


def _proxy_channel(service: str) -> "grpc.Channel":
    """返回经 UDS proxy 的 channel；PROXY_SOCKET_PATH 未设时 raise。"""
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


def sync_invoker_channel() -> "grpc.Channel":
    return _proxy_channel("sync_invoker")


# 旧名保留：留给 mock / 旧脚本
def blockx_channel() -> "grpc.Channel":
    return worker_channel()


# ─── channel factory override（executor 桥接接缝，与 blockdb-py 同款）────────
# executor 内不走真实网络：启动时经 set_channel_factory 注入桥接 channel，把
# gRPC 调用截回 worker 进程（blockdb-py connection.set_channel_factory 的同款
# 接缝）。只有能力服务的 channel getter（localtest_channel 等）消费本工厂；
# notebook 客户面（coordinator/worker/sync_invoker）恒走 proxy、不被拦截。
_channel_factory = None


def set_channel_factory(factory) -> None:
    """安装 channel 工厂（executor 注入；传 None 复位）。

    ``factory(kind: str)`` 返回 channel-like 对象（至少实现 ``unary_unary``）。
    """
    global _channel_factory
    _channel_factory = factory


def localtest_channel():
    """LocalTestService 的 channel。

    executor 内被工厂拦截（kind 即 backend 字符串）；该服务目前只活在 worker
    进程内、无独立 endpoint，故工厂未安装时直接 raise。未来独立部署成真 gRPC
    服务后，这里改走 proxy 路由（_proxy_channel），stub/调用方零改动。
    """
    if _channel_factory is not None:
        return _channel_factory("localtestservice")
    raise RuntimeError(
        "LocalTestService has no reachable endpoint outside the BlockX "
        "executor runtime (channel factory not installed)"
    )


def router_channel():
    """Router 的 channel。

    executor 内被工厂拦截（kind 即 backend 字符串）；该服务目前只活在 worker
    进程内、无独立 endpoint，故工厂未安装时直接 raise。未来独立部署成真 gRPC
    服务后，这里改走 proxy 路由（_proxy_channel），stub/调用方零改动。
    """
    if _channel_factory is not None:
        return _channel_factory("router")
    raise RuntimeError(
        "Router has no reachable endpoint outside the BlockX "
        "executor runtime (channel factory not installed)"
    )
