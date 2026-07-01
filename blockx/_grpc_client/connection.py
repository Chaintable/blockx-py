"""gRPC channel 工厂. auth / TLS 留到 Phase 8 (Q6)。

新流程：
  client → CoordinatorService.ReserveWorkerSlot → {worker_addr, slot_id}
        → WorkerService.SubmitTask(...) at worker_addr
        → WorkerService.WatchTasks / GetTaskResult at worker_addr

endpoint 解析顺序：
  显式参数 > 环境变量 BLOCKX_COORDINATOR_ADDR / BLOCKX_WORKER_ADDR / BLOCKX_SYNC_INVOKER_ADDR
  > BLOCKX_ENV / CHAINTABLE_ENV 选定环境的默认地址（默认 prod；设 =dev 切回 dev/test）
"""

import logging
import os
import random
import time
from functools import lru_cache

import grpc

_LOG = logging.getLogger(__name__)

_COORD_ENV = "BLOCKX_COORDINATOR_ADDR"
_WORKER_ENV = "BLOCKX_WORKER_ADDR"
_SYNC_INVOKER_ENV = "BLOCKX_SYNC_INVOKER_ADDR"

# ─── 环境选择 ────────────────────────────────────────────────────────────────
# 默认连生产环境（_PROD）。要切回 dev/test，设环境变量：
#   BLOCKX_ENV=dev      —— 仅本包切 dev
#   CHAINTABLE_ENV=dev  —— 共享变量，blockx-py / blockdb-py 一起切（本包专属变量优先）
# 取值不分大小写：prod/production → 生产；dev/test/testing/staging → dev/test。
_ENV_VAR = "BLOCKX_ENV"
_SHARED_ENV_VAR = "CHAINTABLE_ENV"
_PROD_TOKENS = frozenset({"prod", "production"})
_DEV_TOKENS = frozenset({"dev", "test", "testing", "staging"})


def _env() -> str:
    """返回 'prod' 或 'dev'（默认 prod）。每次解析现读，便于进程内临时切换 / 测试。"""
    raw = (os.environ.get(_ENV_VAR) or os.environ.get(_SHARED_ENV_VAR) or "prod").strip().lower()
    if raw in _PROD_TOKENS:
        return "prod"
    if raw in _DEV_TOKENS:
        return "dev"
    raise ValueError(
        f"未知 {_ENV_VAR}/{_SHARED_ENV_VAR} 取值 {raw!r}；"
        f"prod 用 {sorted(_PROD_TOKENS)}，dev/test 用 {sorted(_DEV_TOKENS)}"
    )


# 生产环境（默认）：coordinator / worker / sync-invoker 各一个 ELB，统一 :80。
# 见 docs/生产环境/chaintable引擎侧生产环境配置.md。
_PROD = {
    "coord":        "blockx-coordinator-20ab999670379bc0.elb.ap-northeast-1.amazonaws.com:80",
    "worker":       "blockx-worker-11c6960bd596e55d.elb.ap-northeast-1.amazonaws.com:80",
    "sync_invoker": "blockx-sync-invoker-e6269644b6f01850.elb.ap-northeast-1.amazonaws.com:80",
}
# dev/test 环境（dev k8s ELB，统一 :80）：设 BLOCKX_ENV=dev 启用。
# TODO(临时, dev k8s): worker 正常应取 coordinator.ReserveWorkerSlot 返回的 worker_addr，
# 但 dev 拿到的是集群内网地址、客户端不可达；目前只有一个 worker，先 hardcode 到 worker ELB
# （见 task.py submit_and_wait 内同一 TODO）。
_DEV = {
    "coord":        "chaintables-coordinator-dev-28755dcd3c9ee0a3.elb.ap-northeast-1.amazonaws.com:80",
    "worker":       "chaintables-blockx-worker-dev-fdb83af559ffc5b8.elb.ap-northeast-1.amazonaws.com:80",
    "sync_invoker": "chaintables-sync-invoker-dev-3ae7c71d945bdf99.elb.ap-northeast-1.amazonaws.com:80",
}
_DEFAULTS_BY_ENV = {"prod": _PROD, "dev": _DEV}


def _default(key: str) -> str:
    """env 选定环境下某服务（coord / worker / sync_invoker）的默认地址。"""
    return _DEFAULTS_BY_ENV[_env()][key]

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


# x-blockx-worker-addr：coordinator.ReserveWorkerSlot 返回的 slot 所在 worker pod 的集群内网
# 地址。proxy 开启时 worker 的 RPC（SubmitTask/GetTaskResult/WatchTasks）全打到 proxy 的单一
# socket、丢掉了目标 pod 信息，而这些 RPC 的 slot 是 pod-local 的 —— 打到别的 pod 会报
# FAILED_PRECONDITION "slot not in ALLOCATED state"。SDK 把 slot.worker_addr 放进这个 header
# 透传，由 proxy 据此路由到 slot 真正所在的 pod（见 blockx/task.py submit_and_wait；proxy 侧
# 按此 header 路由的改动另行提交）。直连模式（无 proxy）下 SDK 已直接拨到该 pod，header 冗余
# 但无害——worker 忽略未知 metadata。
_WORKER_ROUTE_HEADER = "x-blockx-worker-addr"


def worker_route_metadata(slot_worker_addr):
    """构造把 worker RPC 路由到 slot 所在 pod 的 gRPC metadata（供 proxy 按 header 路由）。

    slot_worker_addr 为空 → 返回 []（无可路由信息，如直连 worker 的旧路径）。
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


@lru_cache(maxsize=None)
def _intercepted_channel(addr: str) -> "grpc.Channel":
    """按地址缓存并复用 gRPC channel（含拦截器链）。

    gRPC channel 线程安全、设计为长期共享。早前每次 RPC 都 grpc.insecure_channel(...)
    新建一个、用完即弃不 close，回填轮询（每 ~1s 一次 GetTaskResult）+ 上千 bundle ×
    每 task 3 个 channel 会把 C-core 后台 polling 线程 / HTTP2 握手反复拉起销毁，CPU 飙高
    （内存不显——churn 而非堆积）。按地址缓存后整个进程对每个 endpoint 只建一个 channel。

    x-instance-id 拦截器是 call-time 现读 INSTANCE_ID 环境变量的，复用 channel 不影响其
    继续随环境变量变化生效。
    """
    return grpc.intercept_channel(
        grpc.insecure_channel(addr, options=_CHANNEL_OPTIONS), *_INTERCEPTORS
    )


# ─── 临时方案：经 UDS 走 emulator / notebook 执行引擎的 proxy（与 blockdb-py 对齐） ──
# 链路：sdk --UDS--> proxy --TCP--> blockx(coordinator / worker / sync-invoker)。设了
# PROXY_SOCKET_PATH（例如 /var/task/proxy.sock）时，三个服务全部打到这一个 socket，由
# proxy 按 gRPC 方法路径 /blockx.<Service>/<Method> 转发到各后端，所以单个 socket 就能承载
# 全部服务。与 blockdb-py connection.py 的 _target() 同款（blockdb 用同名 PROXY_SOCKET_PATH）。
#
# target 优先级（每个服务一致）：
#   显式 addr 参数 > 服务专属 env(BLOCKX_*_ADDR / 兼容 BLOCKX_ENDPOINT) > PROXY_SOCKET_PATH
#   > BLOCKX_ENV / CHAINTABLE_ENV 选定环境的默认 ELB。
# 即「显式指定的地址优先于 proxy」，proxy 只在没有任何显式地址时兜底接管，接管时三个服务全走它。
#
# worker 两跳：coordinator.ReserveWorkerSlot 返回的 slot.worker_addr 是集群内网地址、客户端
# 不可达。proxy 开启时由 submit_and_wait 改用 proxy_target()（见 task.py），让 worker 调用也
# 走这一个 socket，proxy 再按方法路径 /blockx.WorkerService/* 转发到 worker。
# 多 worker 路由：proxy 单条连到 worker ELB、按方法路径转发会被 ELB 轮询打到任意 pod，而
# SubmitTask/GetTaskResult/WatchTasks 的 slot 是 pod-local 的，打错 pod 报
# FAILED_PRECONDITION "slot not in ALLOCATED state"。SDK 侧已把 slot.worker_addr 放进
# x-blockx-worker-addr header 透传（见 worker_route_metadata / task.py）；proxy 侧据此 header
# 路由到对应 pod 的改动另行提交。
_PROXY_ENV = "PROXY_SOCKET_PATH"


def proxy_target():
    """设了 PROXY_SOCKET_PATH 时返回 gRPC UDS target ``unix:<sock>``，否则 None。"""
    sock = os.environ.get(_PROXY_ENV)
    return f"unix:{sock}" if sock else None


# 每个 service 的路由只打印一次：channel 按地址缓存，但首次解析时记一条便于排查走没走 proxy。
_logged_services: set = set()


def _log_route(service: str, target: str, via: str) -> None:
    if service in _logged_services:
        return
    _logged_services.add(service)
    print(f"[blockx] channel service={service} via={via} target={target}", flush=True)


def _target(service: str, addr, env_var: str, default: str) -> str:
    """解析某服务实际要拨的 gRPC target，并记一次路由日志。优先级见上方说明。"""
    override = os.environ.get(env_var) or os.environ.get(_LEGACY_ENV)
    if addr:
        # 调用方传入的显式地址。task.py 在 proxy 开启时会把 worker 的 addr 设为 unix:<sock>，
        # 据前缀把 via 标成 proxy(UDS) 方便日志辨认。
        target = addr
        via = "proxy(UDS)" if addr.startswith("unix:") else "explicit"
    elif override:
        target, via = override, "env"
    elif proxy_target():
        target, via = proxy_target(), "proxy(UDS)"
    else:
        target, via = default, "elb"
    _log_route(service, target, via)
    return target


def _resolve(addr, env_var, default):
    if addr:
        return addr
    return os.environ.get(env_var) or os.environ.get(_LEGACY_ENV) or default


def default_worker_addr() -> str:
    """env 选定环境的 worker 默认地址（BLOCKX_WORKER_ADDR / BLOCKX_ENDPOINT 可覆盖）。"""
    return _resolve(None, _WORKER_ENV, _default("worker"))


def worker_addr_override():
    """显式 worker 地址覆盖（BLOCKX_WORKER_ADDR / BLOCKX_ENDPOINT）；都没设返回 None。

    coordinator 路径下：默认发往 ReserveWorkerSlot 返回的 slot.worker_addr（slot 真正所在的
    worker pod），仅在显式 override 时改发别处（dev / proxy / 集群外联调）。与 default_worker_addr
    的区别：这里不回退到 worker ELB 默认值，没 override 就返回 None 让调用方用 slot.worker_addr。
    """
    return os.environ.get(_WORKER_ENV) or os.environ.get(_LEGACY_ENV)


def coordinator_channel(addr: str = None) -> "grpc.Channel":
    """连 coordinator（默认生产 coordinator ELB；BLOCKX_ENV=dev 切 dev；PROXY_SOCKET_PATH 经 UDS 走 proxy）。带 retry + x-instance-id 拦截器；按地址缓存复用。"""
    return _intercepted_channel(_target("coord", addr, _COORD_ENV, _default("coord")))


def worker_channel(addr: str = None) -> "grpc.Channel":
    """连 worker。addr 来自 coordinator.ReserveWorkerSlot 的 worker_addr（proxy 开启时为 unix:<sock>）。带 retry + x-instance-id 拦截器；按地址缓存复用。"""
    return _intercepted_channel(_target("worker", addr, _WORKER_ENV, _default("worker")))


def sync_invoker_channel(addr: str = None) -> "grpc.Channel":
    """连 sync-invoker 同步函数调用服务（默认生产 ELB；BLOCKX_ENV=dev 切 dev，BLOCKX_SYNC_INVOKER_ADDR 覆盖；PROXY_SOCKET_PATH 经 UDS 走 proxy）。带 retry + x-instance-id 拦截器；按地址缓存复用。"""
    return _intercepted_channel(_target("sync_invoker", addr, _SYNC_INVOKER_ENV, _default("sync_invoker")))


# 旧名保留：直连 worker 的简易入口（不推荐，留给 mock / 旧脚本）
def blockx_channel(endpoint: str = None) -> "grpc.Channel":
    return worker_channel(endpoint)
