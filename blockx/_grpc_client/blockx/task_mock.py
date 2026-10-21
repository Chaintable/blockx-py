"""Mock implementation: returns fake TaskResults directly.

Tests can inject results with set_next_result; the default is success=True with no plugin
results.
"""

from dataclasses import dataclass, field
from typing import List

_next_results: list = []   # queue, consumed front to back
_submitted: list = []       # records submitted TaskInputs for assertions
_submitted_worker_addrs: list = []   # slot_worker_addr of each submit, parallel to _submitted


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
    failure_message: str = ""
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
    _submitted_worker_addrs.clear()
    _slot_seq = 0


def set_next_result(resp: MockGetTaskResultResponse):
    """Push a fake response for the next submit_and_wait to return."""
    _next_results.append(resp)


def get_submitted():
    return list(_submitted)


def get_submitted_worker_addrs():
    """The slot_worker_addr each submit carried (the real client sends it as the routing header)."""
    return list(_submitted_worker_addrs)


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


def reserve_worker_slot(task_id: str, **_):
    global _slot_seq
    _slot_seq += 1
    return MockReserveResponse(
        task_id=task_id,
        worker_addr="mock-worker:50051",
        slot_id=f"mock-slot-{_slot_seq}",
    )


# The real functions also take `cluster` (which worker service to call); the mock has no
# services to tell apart, so it accepts and ignores it -- same as reserve_worker_slot above.
def submit_task(task_input, slot_id: str, slot_worker_addr: str = None, **_):
    _submitted.append(task_input)
    _submitted_worker_addrs.append(slot_worker_addr)
    return MockSubmitResponse(state="ACCEPTED")


def get_task_result(task_id: str, slot_worker_addr: str = None, **_):
    if _next_results:
        return _next_results.pop(0)
    return MockGetTaskResultResponse(task_id=task_id)


def watch_tasks(task_ids, rpc_timeout=None, slot_worker_addr: str = None, **_):
    return iter([])


def submit_and_wait(task_input, poll_interval: float = 0.0, timeout: float = 0.0,
                    ttl_ms: int = 0, use_watch: bool = True, cluster: str = "block"):
    task_id = getattr(task_input, "task_id", "mock-task")
    slot = reserve_worker_slot(task_id)
    submit_task(task_input, slot.slot_id, slot_worker_addr=slot.worker_addr)
    resp = get_task_result(task_id)
    if resp.result is None or getattr(resp, "state", "") == "":
        resp = MockGetTaskResultResponse(
            task_id=task_id,
            state="SUCCEEDED",
            result=MockTaskResult(success=True, execute_result=MockExecuteResult()),
        )
    return resp
