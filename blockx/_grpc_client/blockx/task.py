"""Real 实现：3 个 WorkerService RPC + submit_and_wait 三步封装.

submit_and_wait 流程：
  1. RequestTaskSlot(task_id, ttl_ms) → slot_id
  2. SubmitTask(task=TaskInput, slot_id=...)
  3. 轮询 GetTaskResult(task_id) 直到 response.result 被填（terminal）

TaskState 的具体字符串约定未定（Q8），本轮用 HasField('result') 判断 terminal。
"""

import time

import blockx._grpc_client as grpc_client  # noqa: F401

import blockx_pb2  # noqa: E402
import blockx_pb2_grpc  # noqa: E402

from blockx._grpc_client import connection  # noqa: E402

DEFAULT_TTL_MS = 30_000
DEFAULT_POLL_INTERVAL = 1.0
DEFAULT_TIMEOUT = 60.0


def _stub():
    return blockx_pb2_grpc.WorkerServiceStub(connection.blockx_channel())


def request_task_slot(task_id: str, ttl_ms: int = DEFAULT_TTL_MS):
    return _stub().RequestTaskSlot(
        blockx_pb2.RequestTaskSlotRequest(task_id=task_id, ttl_ms=ttl_ms)
    )


def submit_task(task_input, slot_id: str):
    return _stub().SubmitTask(
        blockx_pb2.SubmitTaskRequest(task=task_input, slot_id=slot_id)
    )


def get_task_result(task_id: str):
    return _stub().GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id)
    )


def submit_and_wait(task_input,
                    poll_interval: float = DEFAULT_POLL_INTERVAL,
                    timeout: float = DEFAULT_TIMEOUT,
                    ttl_ms: int = DEFAULT_TTL_MS):
    """三步提交 + 轮询直至 terminal。返回 GetTaskResultResponse。"""
    task_id = task_input.task_id
    slot = request_task_slot(task_id, ttl_ms=ttl_ms)
    submit_task(task_input, slot.slot_id)

    deadline = time.monotonic() + timeout if timeout > 0 else None
    while True:
        resp = get_task_result(task_id)
        if resp.HasField("result"):
            return resp
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError(f"task {task_id} did not finish in {timeout}s")
        time.sleep(poll_interval)
