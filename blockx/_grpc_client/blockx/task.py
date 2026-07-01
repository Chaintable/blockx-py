"""Real 实现：通过 Coordinator 分配 + WorkerService 提交 / 等待结果.

submit_and_wait 流程（推荐路径，见 docs/blockx-grpc-tutorial.md）：
  1. CoordinatorService.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
  2. WorkerService.SubmitTask(task=TaskInput, slot_id=...) at worker_addr
  3. 终态：优先 WatchTasks（推荐），否则 GetTaskResult 轮询

DTO -> proto 转换在这里完成（上层只持有 dataclass DTO，不依赖 pb2）。
"""

import time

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
                        coordinator_addr: str = None,
                        timeout: float = DEFAULT_RESERVE_TIMEOUT,
                        retry_interval: float = DEFAULT_RESERVE_RETRY_INTERVAL):
    """连 coordinator 获取 (worker_addr, slot_id). 没拿到 slot 会重试到 timeout."""
    stub = coordinator_pb2_grpc.CoordinatorServiceStub(
        connection.coordinator_channel(coordinator_addr)
    )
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


# ---------- worker (direct) ----------

def request_task_slot(task_id: str, ttl_ms: int = DEFAULT_TTL_MS,
                       worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel(worker_addr))
    return stub.RequestTaskSlot(
        blockx_pb2.RequestTaskSlotRequest(task_id=task_id, ttl_ms=ttl_ms)
    )


def submit_task(task_input, slot_id: str, worker_addr: str = None,
                rpc_timeout: float = 10.0, slot_worker_addr: str = None):
    """提交 task 到 worker。

    worker_addr:      实际拨号的传输地址（channel target）—— 直连时是 pod，proxy 开启时是
                      UDS socket，override 时是 worker ELB。
    slot_worker_addr: slot 真正所在的 worker pod 地址（coordinator 返回的 slot.worker_addr）。
                      经 x-blockx-worker-addr header 透传，供 proxy 路由到该 pod（见
                      connection.worker_route_metadata）。两者仅在直连时相等。
    """
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel(worker_addr))
    proto_task = task_input if not hasattr(task_input, "function_call_config") or \
        isinstance(task_input, blockx_pb2.TaskInput) else _to_proto_task_input(task_input)
    return stub.SubmitTask(
        blockx_pb2.SubmitTaskRequest(task=proto_task, slot_id=slot_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def get_task_result(task_id: str, worker_addr: str = None,
                    rpc_timeout: float = 5.0, slot_worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel(worker_addr))
    return stub.GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def watch_tasks(task_ids, worker_addr: str = None,
                rpc_timeout: float = None, slot_worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel(worker_addr))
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
                    coordinator_addr: str = None,
                    worker_addr: str = None,
                    use_watch: bool = True):
    """三段：Coordinator.ReserveWorkerSlot → Worker.SubmitTask → Watch/Poll.

    传入 worker_addr 时跳过 coordinator，直接 Worker.RequestTaskSlot（旧路径）。
    """
    task_id = task_input.task_id

    if worker_addr:
        slot = request_task_slot(task_id, ttl_ms=ttl_ms, worker_addr=worker_addr)
        slot_id = slot.slot_id
        worker = worker_addr
        slot_worker_addr = None  # 直连 worker，channel 已拨到目标 pod，无需路由 header
    else:
        slot = reserve_worker_slot(task_id, coordinator_addr=coordinator_addr,
                                    timeout=timeout)
        slot_id = slot.slot_id
        # 发往 coordinator 返回的 worker_addr —— slot 真正所在的 worker pod。多 worker 下
        # 必须发到这台：若经 worker ELB 轮询会打到别的 pod，那台没有这个 slot，SubmitTask
        # 报 FAILED_PRECONDITION "slot not in ALLOCATED state"。
        # 仍保留显式 override（BLOCKX_WORKER_ADDR / BLOCKX_ENDPOINT）给 dev / 集群外联调。
        # PROXY_SOCKET_PATH 开启时改用 proxy 的 UDS target：slot.worker_addr 是集群内网地址、
        # 客户端不可达，让 worker 调用也走 proxy（proxy 按方法路径转发到 worker）。
        worker = (connection.worker_addr_override()
                  or connection.proxy_target()
                  or slot.worker_addr)
        # proxy / override 场景下 worker 不再是 slot 所在 pod（是 UDS socket 或 ELB），
        # dial 地址已丢失 pod 信息。把 slot.worker_addr 透传进 x-blockx-worker-addr header，
        # 让 proxy 据此路由到该 pod。直连（worker == slot.worker_addr）时 header 冗余但无害。
        # 后续 GetTaskResult / WatchTasks 同样是 pod-local，须带同一 header 回到同台 pod。
        slot_worker_addr = slot.worker_addr

    proto_task = _to_proto_task_input(task_input)
    submit_task(proto_task, slot_id, worker_addr=worker, slot_worker_addr=slot_worker_addr)

    deadline = time.monotonic() + timeout if timeout and timeout > 0 else None

    if use_watch:
        try:
            stream_timeout = max(timeout, 1.0) if timeout and timeout > 0 else None
            for upd in watch_tasks([task_id], worker_addr=worker,
                                    rpc_timeout=stream_timeout,
                                    slot_worker_addr=slot_worker_addr):
                if upd.error:
                    raise RuntimeError(f"task {task_id} unknown to worker: {upd.error}")
                if upd.is_terminal or upd.state in _TERMINAL_STATES:
                    return _adapt_update_to_get_result(upd)
            # 流意外结束，落到轮询兜底
        except Exception:
            # 转 fallback 轮询
            pass

    while True:
        resp = get_task_result(task_id, worker_addr=worker, slot_worker_addr=slot_worker_addr)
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
