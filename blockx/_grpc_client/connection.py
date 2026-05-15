"""gRPC channel 工厂. auth / TLS 留到 Phase 8 (Q6)。

新流程：
  client → CoordinatorService.ReserveWorkerSlot → {worker_addr, slot_id}
        → WorkerService.SubmitTask(...) at worker_addr
        → WorkerService.WatchTasks / GetTaskResult at worker_addr

endpoint 解析顺序：
  显式参数 > 环境变量 BLOCKX_COORDINATOR_ADDR / BLOCKX_WORKER_ADDR > 默认值
"""

import os
import grpc

_COORD_ENV = "BLOCKX_COORDINATOR_ADDR"
_WORKER_ENV = "BLOCKX_WORKER_ADDR"

_DEFAULT_COORD = "172.24.163.216:9215"   # dev2；可用 BLOCKX_COORDINATOR_ADDR 覆盖
_DEFAULT_WORKER = "172.24.163.216:9216"  # dev2；正常流程由 coordinator.ReserveWorkerSlot 返回，default 仅 fallback

# 兼容老变量名 BLOCKX_ENDPOINT —— 老脚本可能用它指 coordinator
_LEGACY_ENV = "BLOCKX_ENDPOINT"

# gRPC 默认 max_receive_message_length = 4MB，对 callList × 大行 / handler_result
# 容易超。统一抬到 64MB。
_MAX_MSG_BYTES = 64 * 1024 * 1024
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", _MAX_MSG_BYTES),
    ("grpc.max_send_message_length", _MAX_MSG_BYTES),
]


def _resolve(addr, env_var, default):
    if addr:
        return addr
    return os.environ.get(env_var) or os.environ.get(_LEGACY_ENV) or default


def coordinator_channel(addr: str = None) -> "grpc.Channel":
    """连 coordinator（默认 dev2 上 9215）。"""
    return grpc.insecure_channel(_resolve(addr, _COORD_ENV, _DEFAULT_COORD), options=_CHANNEL_OPTIONS)


def worker_channel(addr: str = None) -> "grpc.Channel":
    """连 worker。addr 来自 coordinator.ReserveWorkerSlot 的 worker_addr。"""
    return grpc.insecure_channel(_resolve(addr, _WORKER_ENV, _DEFAULT_WORKER), options=_CHANNEL_OPTIONS)


# 旧名保留：直连 worker 的简易入口（不推荐，留给 mock / 旧脚本）
def blockx_channel(endpoint: str = None) -> "grpc.Channel":
    return worker_channel(endpoint)


_FUNCTION_ENV = "BLOCKX_FUNCTION_SOCKET"
_DEFAULT_FUNCTION = "unix:///var/run/blockx-function.sock"

def function_channel(addr: str = None) -> "grpc.Channel":
    """连 function call 代理，默认走 domain socket。"""
    endpoint = _resolve(addr, _FUNCTION_ENV, _DEFAULT_FUNCTION)
    return grpc.insecure_channel(endpoint, options=_CHANNEL_OPTIONS)

