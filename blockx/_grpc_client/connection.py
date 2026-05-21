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

# dev k8s：coordinator / worker 各一个 ELB，统一 :80 暴露 gRPC。可用对应环境变量覆盖。
_DEFAULT_COORD = "chaintables-coordinator-dev-28755dcd3c9ee0a3.elb.ap-northeast-1.amazonaws.com:80"
# TODO(临时, dev k8s): 正常流程 worker_addr 由 coordinator.ReserveWorkerSlot 返回，但 dev
# 环境拿到的是集群内网地址、客户端不可达；目前只有一个 worker，先 hardcode 到 worker ELB。
# 后续 worker 可达 / 多 worker 时改回「以 coordinator 返回的 worker_addr 为准」。
_DEFAULT_WORKER = "chaintables-blockx-worker-dev-fdb83af559ffc5b8.elb.ap-northeast-1.amazonaws.com:80"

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
    """连 coordinator（默认 dev k8s 的 coordinator ELB）。"""
    return grpc.insecure_channel(_resolve(addr, _COORD_ENV, _DEFAULT_COORD), options=_CHANNEL_OPTIONS)


def worker_channel(addr: str = None) -> "grpc.Channel":
    """连 worker。addr 来自 coordinator.ReserveWorkerSlot 的 worker_addr。"""
    return grpc.insecure_channel(_resolve(addr, _WORKER_ENV, _DEFAULT_WORKER), options=_CHANNEL_OPTIONS)


# 旧名保留：直连 worker 的简易入口（不推荐，留给 mock / 旧脚本）
def blockx_channel(endpoint: str = None) -> "grpc.Channel":
    return worker_channel(endpoint)
