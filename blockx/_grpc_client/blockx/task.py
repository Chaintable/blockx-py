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
DEFAULT_POLL_INTERVAL = 0.2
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
                rpc_timeout: float = 10.0):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel(worker_addr))
    proto_task = task_input if not hasattr(task_input, "function_call_config") or \
        isinstance(task_input, blockx_pb2.TaskInput) else _to_proto_task_input(task_input)
    return stub.SubmitTask(
        blockx_pb2.SubmitTaskRequest(task=proto_task, slot_id=slot_id),
        timeout=rpc_timeout,
    )


def get_task_result(task_id: str, worker_addr: str = None,
                    rpc_timeout: float = 5.0):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel(worker_addr))
    return stub.GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id),
        timeout=rpc_timeout,
    )


def watch_tasks(task_ids, worker_addr: str = None,
                rpc_timeout: float = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel(worker_addr))
    req = blockx_pb2.WatchTasksRequest(task_ids=list(task_ids))
    return stub.WatchTasks(req, timeout=rpc_timeout)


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
    else:
        slot = reserve_worker_slot(task_id, coordinator_addr=coordinator_addr,
                                    timeout=timeout)
        slot_id = slot.slot_id
        # TODO(临时, dev k8s): 正常应 worker = slot.worker_addr，但 coordinator 返回的是
        # worker pod 的集群内网地址，开发环境客户端不可达。目前只有一个 worker，先忽略返回
        # 值、hardcode 到 worker ELB（connection._DEFAULT_WORKER / BLOCKX_WORKER_ADDR）。
        # 后续 worker 可达 / 多 worker 时删掉本行，恢复 worker = slot.worker_addr。
        worker = connection._resolve(None, connection._WORKER_ENV,
                                     connection._DEFAULT_WORKER)

    proto_task = _to_proto_task_input(task_input)
    submit_task(proto_task, slot_id, worker_addr=worker)

    deadline = time.monotonic() + timeout if timeout and timeout > 0 else None

    if use_watch:
        try:
            stream_timeout = max(timeout, 1.0) if timeout and timeout > 0 else None
            for upd in watch_tasks([task_id], worker_addr=worker,
                                    rpc_timeout=stream_timeout):
                if upd.error:
                    raise RuntimeError(f"task {task_id} unknown to worker: {upd.error}")
                if upd.is_terminal or upd.state in _TERMINAL_STATES:
                    return _adapt_update_to_get_result(upd)
            # 流意外结束，落到轮询兜底
        except Exception:
            # 转 fallback 轮询
            pass

    while True:
        resp = get_task_result(task_id, worker_addr=worker)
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
