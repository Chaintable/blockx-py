"""Real 实现：通过 Coordinator 分配 + WorkerService 提交 / 等待结果.

所有连接经 UDS proxy（PROXY_SOCKET_PATH 必须设置），未设时 raise RuntimeError。

submit_and_wait 流程：
  1. CoordinatorService.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
  2. WorkerService.SubmitTask(task=TaskInput, slot_id=...) via proxy
     proxy 按 x-blockx-worker-addr header 路由到 slot 所在 pod
  3. 终态：优先 WatchTasks（推荐），否则 GetTaskResult 轮询

DTO -> proto 转换在这里完成（上层只持有 dataclass DTO，不依赖 pb2）。
"""

import time

import grpc  # noqa: E402
import blockx._grpc_client as grpc_client  # noqa: F401  # pb2 path 注入

import blockx_pb2  # noqa: E402
import blockx_pb2_grpc  # noqa: E402
import coordinator_pb2  # noqa: E402
import coordinator_pb2_grpc  # noqa: E402

from blockx._grpc_client import connection  # noqa: E402

DEFAULT_TTL_MS = 30_000
DEFAULT_POLL_INTERVAL = 1.0
DEFAULT_TIMEOUT = 60.0
DEFAULT_RESERVE_TIMEOUT = 30.0
DEFAULT_RESERVE_RETRY_INTERVAL = 0.1

_TERMINAL_STATES = {"SUCCEEDED", "FAILED"}


# ---------- proto helpers ----------

def _to_proto_task_input(dto) -> "blockx_pb2.TaskInput":
    fcc = blockx_pb2.FunctionCallConfig(
        type=getattr(dto.function_call_config, "type", "") or "",
        config=getattr(dto.function_call_config, "config", b"") or b"",
    )
    rh = blockx_pb2.ResultHandler(
        type=getattr(dto.result_handler, "type", "") or "",
        config=getattr(dto.result_handler, "config", b"") or b"",
    )
    return blockx_pb2.TaskInput(
        task_id=dto.task_id,
        function_call_config=fcc,
        result_handler=rh,
    )


# ---------- coordinator ----------

def reserve_worker_slot(task_id: str,
                        timeout: float = DEFAULT_RESERVE_TIMEOUT,
                        retry_interval: float = DEFAULT_RESERVE_RETRY_INTERVAL):
    """连 coordinator 获取 (worker_addr, slot_id). 没拿到 slot 会重试到 timeout."""
    stub = coordinator_pb2_grpc.CoordinatorServiceStub(connection.coordinator_channel())
    deadline = time.monotonic() + timeout
    last_err = None
    while True:
        try:
            resp = stub.ReserveWorkerSlot(
                coordinator_pb2.ReserveWorkerSlotRequest(task_id=task_id)
            )
            if resp.slot_id:
                return resp
        except Exception as e:  # noqa: BLE001
            last_err = e
        if time.monotonic() >= deadline:
            if last_err is not None:
                raise last_err
            raise TimeoutError(f"reserve slot timeout for task {task_id}")
        time.sleep(retry_interval)


# ---------- worker ----------

def submit_task(task_input, slot_id: str,
                rpc_timeout: float = 10.0, slot_worker_addr: str = None):
    """提交 task 到 worker via proxy。

    slot_worker_addr: coordinator 返回的 slot.worker_addr（slot 所在 pod 的集群内网地址），
                      经 x-blockx-worker-addr header 透传，proxy 据此路由到该 pod。
    """
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel())
    proto_task = task_input if not hasattr(task_input, "function_call_config") or \
        isinstance(task_input, blockx_pb2.TaskInput) else _to_proto_task_input(task_input)
    return stub.SubmitTask(
        blockx_pb2.SubmitTaskRequest(task=proto_task, slot_id=slot_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def get_task_result(task_id: str,
                    rpc_timeout: float = 5.0, slot_worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel())
    return stub.GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def watch_tasks(task_ids, rpc_timeout: float = None, slot_worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel())
    req = blockx_pb2.WatchTasksRequest(task_ids=list(task_ids))
    return stub.WatchTasks(
        req, timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


# ---------- high-level submit_and_wait ----------

def submit_and_wait(task_input,
                    poll_interval: float = DEFAULT_POLL_INTERVAL,
                    timeout: float = DEFAULT_TIMEOUT,
                    ttl_ms: int = DEFAULT_TTL_MS,
                    use_watch: bool = True):
    """三段：Coordinator.ReserveWorkerSlot → Worker.SubmitTask → Watch/Poll。

    所有连接经 UDS proxy（PROXY_SOCKET_PATH 必须设置）。
    proxy 按 x-blockx-worker-addr header 把 worker RPC 路由到 slot 所在 pod。
    """
    task_id = task_input.task_id

    slot = reserve_worker_slot(task_id, timeout=timeout)
    if not slot.worker_addr:
        raise RuntimeError(
            f"coordinator returned empty worker_addr for slot {slot.slot_id}, "
            f"task {task_id}; cannot route worker RPCs to the correct pod"
        )
    slot_id = slot.slot_id
    # slot.worker_addr 是 slot 所在 pod 的集群内网地址，经 x-blockx-worker-addr header
    # 透传给 proxy，由 proxy 直连到该 pod（避免 ELB 轮询打到别的 pod 触发
    # FAILED_PRECONDITION "slot not in ALLOCATED state"）。
    slot_worker_addr = slot.worker_addr

    proto_task = _to_proto_task_input(task_input)
    submit_task(proto_task, slot_id, slot_worker_addr=slot_worker_addr)

    deadline = time.monotonic() + timeout if timeout and timeout > 0 else None

    if use_watch:
        try:
            stream_timeout = max(timeout, 1.0) if timeout and timeout > 0 else None
            for upd in watch_tasks([task_id], rpc_timeout=stream_timeout,
                                    slot_worker_addr=slot_worker_addr):
                if upd.error:
                    raise RuntimeError(f"task {task_id} unknown to worker: {upd.error}")
                if upd.is_terminal or upd.state in _TERMINAL_STATES:
                    return _adapt_update_to_get_result(upd)
            # 流意外结束，落到轮询兜底
        except grpc.RpcError:
            # gRPC 传输层错误（连接断开/超时等）→ fallback 到 get_task_result 轮询。
            # 业务语义错误（RuntimeError）放行，让调用方直接看到。
            pass

    while True:
        resp = get_task_result(task_id, slot_worker_addr=slot_worker_addr)
        state = getattr(resp, "state", "")
        if resp.HasField("result") or state in _TERMINAL_STATES:
            return resp
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError(f"task {task_id} did not finish in {timeout}s")
        time.sleep(poll_interval)


def _adapt_update_to_get_result(upd) -> "blockx_pb2.GetTaskResultResponse":
    """把 TaskUpdate 包成 GetTaskResultResponse 让上层只用一种结构."""
    resp = blockx_pb2.GetTaskResultResponse(
        task_id=upd.task_id,
        state=upd.state,
    )
    if upd.HasField("result"):
        resp.result.CopyFrom(upd.result)
    return resp
