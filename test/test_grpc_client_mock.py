"""Smoke tests for grpc_client mock mode (blockx-only)."""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import grpc_client  # noqa: E402,F401
from grpc_client import mode  # noqa: E402
from grpc_client import blockx as x_client  # noqa: E402
from grpc_client.blockx import task_mock  # noqa: E402


class GrpcClientMockSmoke(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        task_mock.reset()

    def tearDown(self):
        mode.set_mock(False)

    def test_mode_switch(self):
        self.assertTrue(mode.is_mock())
        mode.set_mock(False)
        self.assertFalse(mode.is_mock())
        mode.set_mock(True)
        self.assertTrue(mode.is_mock())

    def test_submit_and_wait_default_success(self):
        class FakeTaskInput:
            task_id = "task-1"

        resp = x_client.submit_and_wait(FakeTaskInput())
        self.assertEqual(resp.state, "SUCCEEDED")
        self.assertTrue(resp.result.success)
        self.assertEqual(len(task_mock.get_submitted()), 1)

    def test_submit_and_wait_three_steps(self):
        class FakeTaskInput:
            task_id = "task-2"

        slot = x_client.request_task_slot("task-2")
        self.assertTrue(slot.slot_id.startswith("mock-slot-"))
        x_client.submit_task(FakeTaskInput(), slot.slot_id)
        resp = x_client.get_task_result("task-2")
        self.assertTrue(resp.result.success)

    def test_submit_and_wait_injected_failure(self):
        from grpc_client.blockx.task_mock import (
            MockGetTaskResultResponse, MockTaskResult, MockExecuteResult,
        )
        task_mock.set_next_result(MockGetTaskResultResponse(
            task_id="task-3",
            state="FAILED",
            result=MockTaskResult(
                success=False,
                execute_result=MockExecuteResult(failure_code="BOOM", retryable=False),
            ),
        ))

        class FakeTaskInput:
            task_id = "task-3"

        resp = x_client.submit_and_wait(FakeTaskInput())
        self.assertFalse(resp.result.success)
        self.assertEqual(resp.result.execute_result.failure_code, "BOOM")


if __name__ == "__main__":
    unittest.main()
