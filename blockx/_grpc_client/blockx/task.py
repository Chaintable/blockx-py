"""Real 实现：通过 Coordinator 分配 + WorkerService 提交 / 等待结果.

所有连接经 UDS proxy（PROXY_SOCKET_PATH 必须设置），未设时 raise RuntimeError。

submit_and_wait 流程：
  1. CoordinatorService.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
  2. WorkerService.SubmitTask(task=TaskInput, slot_id=...) via proxy
     proxy 按 x-blockx-worker-addr header 路由到 slot 所在 pod
  3. 终态：默认持续维持/重建 WatchTasks；仅显式 use_watch=False 时轮询

DTO -> proto 转换在这里完成（上层只持有 dataclass DTO，不依赖 pb2）。
"""

import logging
import os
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
DEFAULT_RESERVE_TIMEOUT = 30.0
DEFAULT_RESERVE_RETRY_INTERVAL = 0.1

# submit 的 timeout 现在是「任务在 worker 上的执行上限」（秒）→ TaskInput.task_timeout_ms，
# 由 worker enforce（到点 kill、返回 TIMED_OUT），不再是「客户端等多久」。
# 客户端自己仍需一个等待上限，纯防 proxy/worker 异常时 SDK 永久挂死：SDK 走本地 UDS proxy，
# gRPC keepalive 探不到上游死连接，app 层 deadline 是唯一防挂手段，所以不能无限等。
#   - 有执行上限 T：客户端等 T + GRACE —— 留出 worker kill→发终态→过 proxy 的时间，让 worker 的
#     TIMED_OUT 终态赢过客户端超时（否则拿不到干净的失败结果，只剩难看的 TimeoutError）。
#   - 无执行上限（task_timeout_ms=0 走 worker 默认，SDK 不知其值）：退回固定 CEILING。
CLIENT_WAIT_GRACE = 30.0
CLIENT_WAIT_CEILING = float(os.environ.get("BLOCKX_TASK_CLIENT_WAIT_CEILING", "3600"))

_TERMINAL_STATES = {"SUCCEEDED", "FAILED"}
_WATCH_RETRYABLE_STATUS = {
    grpc.StatusCode.CANCELLED,
    grpc.StatusCode.UNKNOWN,
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.INTERNAL,
}
_WATCH_RETRY_INITIAL_BACKOFF = 0.2
_WATCH_RETRY_MAX_BACKOFF = 5.0

_LOG = logging.getLogger(__name__)


# ---------- proto helpers ----------

def _to_proto_task_input(dto, task_timeout_ms: int = 0) -> "blockx_pb2.TaskInput":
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
        task_timeout_ms=int(task_timeout_ms or 0),  # 0 = worker 默认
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
                    timeout: float = None,
                    ttl_ms: int = DEFAULT_TTL_MS,
                    use_watch: bool = True):
    """三段：Coordinator.ReserveWorkerSlot → Worker.SubmitTask → Watch/Poll。

    所有连接经 UDS proxy（PROXY_SOCKET_PATH 必须设置）。
    proxy 按 x-blockx-worker-addr header 把 worker RPC 路由到 slot 所在 pod。

    timeout：任务在 worker 上的执行上限（秒）→ TaskInput.task_timeout_ms，由 worker enforce；
    None/<=0 用 worker 默认。客户端等待由此派生（见 CLIENT_WAIT_*），不单独暴露。
    """
    task_id = task_input.task_id

    # timeout = 执行上限（秒）→ wire 的 task_timeout_ms（ms）；None/<=0 → 0＝worker 默认。
    task_timeout_ms = int(timeout * 1000) if timeout and timeout > 0 else 0
    # 客户端等待兜底：有执行上限用 T+grace，否则退回 ceiling（见常量注释）。
    client_wait = (timeout + CLIENT_WAIT_GRACE) if timeout and timeout > 0 else CLIENT_WAIT_CEILING

    # 抢 slot 是控制面开销，用它自己的 DEFAULT_RESERVE_TIMEOUT，不复用执行上限。
    slot = reserve_worker_slot(task_id)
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

    proto_task = _to_proto_task_input(task_input, task_timeout_ms=task_timeout_ms)
    submit_task(proto_task, slot_id, slot_worker_addr=slot_worker_addr)

    deadline = time.monotonic() + client_wait

    if use_watch:
        return _wait_with_watch(
            task_id, slot_worker_addr, deadline, client_wait, timeout,
        )
    return _wait_with_polling(
        task_id, slot_worker_addr, deadline, client_wait, timeout, poll_interval,
    )


def _wait_with_watch(task_id: str, slot_worker_addr: str, deadline: float,
                     client_wait: float, timeout: float):
    """Keep a WatchTasks stream alive until the task reaches terminal.

    A transport failure triggers one GetTaskResult confirmation. Polling may
    discover terminal state, but a running task always returns to WatchTasks so
    the worker's disconnect grace is renewed by an actual stream.
    """
    backoff = _WATCH_RETRY_INITIAL_BACKOFF
    attempt = 0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _raise_client_timeout(task_id, client_wait, timeout)

        attempt += 1
        try:
            for upd in watch_tasks(
                [task_id], rpc_timeout=remaining,
                slot_worker_addr=slot_worker_addr,
            ):
                if upd.error:
                    raise RuntimeError(
                        f"task {task_id} unknown to worker: {upd.error}"
                    )
                if upd.is_terminal or upd.state in _TERMINAL_STATES:
                    return _adapt_update_to_get_result(upd)
            # A running stream must not end without a terminal update. Confirm
            # current state once, then rebuild the Watch.
            watch_error = None
        except grpc.RpcError as exc:
            if time.monotonic() >= deadline:
                _raise_client_timeout(task_id, client_wait, timeout)
            if not _is_retryable_watch_error(exc):
                raise
            watch_error = exc

        terminal = _get_terminal_during_reconnect(
            task_id, slot_worker_addr, deadline,
        )
        if terminal is not None:
            return terminal

        sleep_for = min(backoff, max(0.0, deadline - time.monotonic()))
        if sleep_for <= 0:
            _raise_client_timeout(task_id, client_wait, timeout)
        if watch_error is None:
            _LOG.warning(
                "WatchTasks stream ended before terminal for task %s; "
                "reconnecting in %.2fs (attempt %d)",
                task_id, sleep_for, attempt,
            )
        else:
            _LOG.warning(
                "WatchTasks transport error for task %s (%s); reconnecting "
                "in %.2fs (attempt %d)",
                task_id, watch_error.code().name, sleep_for, attempt,
            )
        time.sleep(sleep_for)
        backoff = min(_WATCH_RETRY_MAX_BACKOFF, backoff * 2)


def _get_terminal_during_reconnect(task_id: str, slot_worker_addr: str,
                                   deadline: float):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return None
    try:
        resp = get_task_result(
            task_id,
            rpc_timeout=min(5.0, remaining),
            slot_worker_addr=slot_worker_addr,
        )
    except grpc.RpcError as exc:
        if _is_retryable_watch_error(exc):
            return None
        raise
    if _is_terminal_response(resp):
        return resp
    return None


def _wait_with_polling(task_id: str, slot_worker_addr: str, deadline: float,
                       client_wait: float, timeout: float,
                       poll_interval: float):
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _raise_client_timeout(task_id, client_wait, timeout)
        resp = get_task_result(
            task_id,
            rpc_timeout=min(5.0, remaining),
            slot_worker_addr=slot_worker_addr,
        )
        if _is_terminal_response(resp):
            return resp
        sleep_for = min(poll_interval, max(0.0, deadline - time.monotonic()))
        if sleep_for <= 0:
            _raise_client_timeout(task_id, client_wait, timeout)
        time.sleep(sleep_for)


def _is_terminal_response(resp) -> bool:
    state = getattr(resp, "state", "")
    return resp.HasField("result") or state in _TERMINAL_STATES


def _is_retryable_watch_error(exc: grpc.RpcError) -> bool:
    return exc.code() in _WATCH_RETRYABLE_STATUS


def _raise_client_timeout(task_id: str, client_wait: float,
                          timeout: float) -> None:
    exec_desc = f"{timeout:.0f}s" if timeout and timeout > 0 else "worker default"
    raise TimeoutError(
        f"client gave up after {client_wait:.0f}s waiting for task {task_id} result "
        f"(exec limit={exec_desc}; task may still be terminating on worker)"
    )


def _adapt_update_to_get_result(upd) -> "blockx_pb2.GetTaskResultResponse":
    """把 TaskUpdate 包成 GetTaskResultResponse 让上层只用一种结构."""
    resp = blockx_pb2.GetTaskResultResponse(
        task_id=upd.task_id,
        state=upd.state,
    )
    if upd.HasField("result"):
        resp.result.CopyFrom(upd.result)
    return resp
