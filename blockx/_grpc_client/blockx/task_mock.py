"""Mock 实现：直接返回假 TaskResult.

测试可通过 set_next_result 注入结果；默认 success=True 且无 plugin results。
"""

from dataclasses import dataclass, field
from typing import List

_next_results: list = []   # 队列，前进式消费
_submitted: list = []       # 记录提交过的 TaskInput 供断言


@dataclass
class MockPluginResult:
    plugin_name: str = ""
    success: bool = True
    failure_code: str = ""
    result: bytes = b""


@dataclass
class MockExecuteResult:
    failure_code: str = ""
    retryable: bool = False
    plugin_results: List[MockPluginResult] = field(default_factory=list)


@dataclass
class MockTaskResult:
    success: bool = True
    execute_result: MockExecuteResult = field(default_factory=MockExecuteResult)


@dataclass
class MockGetTaskResultResponse:
    task_id: str = ""
    state: str = "SUCCEEDED"
    result: MockTaskResult = field(default_factory=MockTaskResult)


_slot_seq = 0


def reset():
    global _slot_seq
    _next_results.clear()
    _submitted.clear()
    _slot_seq = 0


def set_next_result(resp: MockGetTaskResultResponse):
    """push 一个假响应供下一次 submit_and_wait 使用。"""
    _next_results.append(resp)


def get_submitted():
    return list(_submitted)


@dataclass
class MockSlotResponse:
    slot_id: str = ""
    state: str = "ACCEPTED"


@dataclass
class MockSubmitResponse:
    state: str = "ACCEPTED"


@dataclass
class MockReserveResponse:
    task_id: str = ""
    worker_addr: str = ""
    slot_id: str = ""


def request_task_slot(task_id: str, ttl_ms: int = 0, worker_addr: str = None):
    global _slot_seq
    _slot_seq += 1
    return MockSlotResponse(slot_id=f"mock-slot-{_slot_seq}", state="ACCEPTED")


def reserve_worker_slot(task_id: str, coordinator_addr: str = None, **_):
    global _slot_seq
    _slot_seq += 1
    return MockReserveResponse(
        task_id=task_id,
        worker_addr=coordinator_addr or "mock-worker:50051",
        slot_id=f"mock-slot-{_slot_seq}",
    )


def submit_task(task_input, slot_id: str, worker_addr: str = None,
                route_worker_addr: str = None):
    _submitted.append(task_input)
    return MockSubmitResponse(state="ACCEPTED")


def get_task_result(task_id: str, worker_addr: str = None,
                    route_worker_addr: str = None):
    if _next_results:
        return _next_results.pop(0)
    return MockGetTaskResultResponse(task_id=task_id)


def watch_tasks(task_ids, worker_addr: str = None, rpc_timeout=None,
                route_worker_addr: str = None):
    return iter([])


def submit_and_wait(task_input, poll_interval: float = 0.0, timeout: float = 0.0,
                    ttl_ms: int = 0, coordinator_addr: str = None,
                    worker_addr: str = None, use_watch: bool = True):
    task_id = getattr(task_input, "task_id", "mock-task")
    slot = request_task_slot(task_id, ttl_ms)
    submit_task(task_input, slot.slot_id)
    resp = get_task_result(task_id)
    if resp.result is None or getattr(resp, "state", "") == "":
        resp = MockGetTaskResultResponse(
            task_id=task_id,
            state="SUCCEEDED",
            result=MockTaskResult(success=True, execute_result=MockExecuteResult()),
        )
    return resp
