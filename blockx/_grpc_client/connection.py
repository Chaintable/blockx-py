"""gRPC channel 工厂. auth / TLS 留到 Phase 8 (Q6)。

新流程：
  client → CoordinatorService.ReserveWorkerSlot → {worker_addr, slot_id}
        → WorkerService.SubmitTask(...) at worker_addr
        → WorkerService.WatchTasks / GetTaskResult at worker_addr

endpoint 解析顺序：
  显式参数 > 环境变量 BLOCKX_COORDINATOR_ADDR / BLOCKX_WORKER_ADDR > 默认值
"""

import logging
import os
import random
import time

import grpc

_LOG = logging.getLogger(__name__)

_COORD_ENV = "BLOCKX_COORDINATOR_ADDR"
_WORKER_ENV = "BLOCKX_WORKER_ADDR"
_SYNC_INVOKER_ENV = "BLOCKX_SYNC_INVOKER_ADDR"

# dev k8s：coordinator / worker 各一个 ELB，统一 :80 暴露 gRPC。可用对应环境变量覆盖。
_DEFAULT_COORD = "chaintables-coordinator-dev-28755dcd3c9ee0a3.elb.ap-northeast-1.amazonaws.com:80"
# TODO(临时, dev k8s): 正常流程 worker_addr 由 coordinator.ReserveWorkerSlot 返回，但 dev
# 环境拿到的是集群内网地址、客户端不可达；目前只有一个 worker，先 hardcode 到 worker ELB。
# 后续 worker 可达 / 多 worker 时改回「以 coordinator 返回的 worker_addr 为准」。
_DEFAULT_WORKER = "chaintables-blockx-worker-dev-fdb83af559ffc5b8.elb.ap-northeast-1.amazonaws.com:80"
# sync-invoker：独立部署的同步函数调用服务（gRPC unary）。dev k8s 单独一个 ELB，统一 :80。
# 可用 BLOCKX_SYNC_INVOKER_ADDR 覆盖。见 docs/function_invoker/sync_invoker.md。
_DEFAULT_SYNC_INVOKER = "chaintables-sync-invoker-dev-3ae7c71d945bdf99.elb.ap-northeast-1.amazonaws.com:80"

# 兼容老变量名 BLOCKX_ENDPOINT —— 老脚本可能用它指 coordinator
_LEGACY_ENV = "BLOCKX_ENDPOINT"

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
    """coordinator + worker 通用：每个出站 RPC 都带上 x-instance-id。

    SDK 现用到的 RPC 全是 unary-unary（ReserveWorkerSlot / RequestTaskSlot /
    SubmitTask / GetTaskResult）+ unary-stream（WatchTasks），两类都覆盖。
    """

    def intercept_unary_unary(self, continuation, client_call_details, request):
        return continuation(_augment(client_call_details), request)

    def intercept_unary_stream(self, continuation, client_call_details, request):
        return continuation(_augment(client_call_details), request)


_INSTANCE_ID_INTERCEPTOR = _InstanceIdInterceptor()


# ---- 传输层重试 -------------------------------------------------------------
# 只针对瞬时的 UNAVAILABLE（含 dev 环境 worker ELB 偶发的 DNS 解析失败 / 冷启动）。
# 只重 unary-unary（ReserveWorkerSlot / SubmitTask / GetTaskResult 等）；WatchTasks 是
# unary-stream，流中断不在这里重——submit_and_wait 有「watch 失败 → GetTaskResult 轮询」兜底。
# 不重 CANCELLED（多为调用方/父 context 主动取消）与 DEADLINE_EXCEEDED（重试只会再次超时，
# 且对非幂等写有重复副作用）。UNAVAILABLE 几乎都发生在请求到达 server 之前，重发安全——这也是
# gRPC 官方把它列为可重试的原因；SubmitTask 同理可重。
_RETRYABLE_STATUS = (grpc.StatusCode.UNAVAILABLE,)
# 如需与 function._status_retryable 对齐，把 grpc.StatusCode.RESOURCE_EXHAUSTED 加进上面元组即可。

# 总尝试次数（含首次）。dev 环境想临时调大可设 BLOCKX_GRPC_MAX_RETRY。
_RETRY_MAX_ATTEMPTS = max(1, int(os.environ.get("BLOCKX_GRPC_MAX_RETRY", "3")))
_RETRY_INITIAL_BACKOFF = 0.2   # 秒
_RETRY_MAX_BACKOFF = 5.0       # 秒
_RETRY_MULTIPLIER = 2.0


def _retry_backoff(attempt: int) -> float:
    """指数退避 + full jitter（attempt 从 0 开始）。"""
    ceiling = min(_RETRY_MAX_BACKOFF,
                  _RETRY_INITIAL_BACKOFF * (_RETRY_MULTIPLIER ** attempt))
    return random.uniform(0.0, ceiling)


class _RetryInterceptor(grpc.UnaryUnaryClientInterceptor):
    """unary-unary 调用遇 UNAVAILABLE 时指数退避重试，最多 _RETRY_MAX_ATTEMPTS 次。

    grpc 的 continuation 在 RPC 失败时返回 grpc.RpcError（已捕获、未抛出），成功时返回
    _UnaryOutcome（见 grpc/_interceptor.py）；据此判断是否重试，非 RpcError 一律交回上层。
    """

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

# 链顺序：retry 在外、instance-id 在内 —— 每次重试都重新注入 x-instance-id（重读环境变量）。
_INTERCEPTORS = (_RETRY_INTERCEPTOR, _INSTANCE_ID_INTERCEPTOR)


def _intercepted(channel) -> "grpc.Channel":
    return grpc.intercept_channel(channel, *_INTERCEPTORS)


def _resolve(addr, env_var, default):
    if addr:
        return addr
    return os.environ.get(env_var) or os.environ.get(_LEGACY_ENV) or default


def coordinator_channel(addr: str = None) -> "grpc.Channel":
    """连 coordinator（默认 dev k8s 的 coordinator ELB）。带 retry + x-instance-id 拦截器。"""
    channel = grpc.insecure_channel(_resolve(addr, _COORD_ENV, _DEFAULT_COORD), options=_CHANNEL_OPTIONS)
    return _intercepted(channel)


def worker_channel(addr: str = None) -> "grpc.Channel":
    """连 worker。addr 来自 coordinator.ReserveWorkerSlot 的 worker_addr。带 retry + x-instance-id 拦截器。"""
    channel = grpc.insecure_channel(_resolve(addr, _WORKER_ENV, _DEFAULT_WORKER), options=_CHANNEL_OPTIONS)
    return _intercepted(channel)


def sync_invoker_channel(addr: str = None) -> "grpc.Channel":
    """连 sync-invoker 同步函数调用服务（默认 dev k8s ELB，BLOCKX_SYNC_INVOKER_ADDR 覆盖）。带 retry + x-instance-id 拦截器。"""
    channel = grpc.insecure_channel(
        _resolve(addr, _SYNC_INVOKER_ENV, _DEFAULT_SYNC_INVOKER), options=_CHANNEL_OPTIONS
    )
    return _intercepted(channel)


# 旧名保留：直连 worker 的简易入口（不推荐，留给 mock / 旧脚本）
def blockx_channel(endpoint: str = None) -> "grpc.Channel":
    return worker_channel(endpoint)
