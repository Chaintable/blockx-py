import time
import unittest
from types import SimpleNamespace
from unittest import mock

import grpc

import blockx._grpc_client as grpc_client  # noqa: F401
import blockx_pb2

from blockx._grpc_client.blockx import task
from blockx import _backfill


class FakeRpcError(grpc.RpcError):
    def __init__(self, status):
        super().__init__()
        self._status = status

    def code(self):
        return self._status

    def details(self):
        return self._status.name


def stream_error(status):
    def iterator():
        raise FakeRpcError(status)
        yield  # pragma: no cover

    return iterator()


def running_result(task_id="task-1"):
    return blockx_pb2.GetTaskResultResponse(task_id=task_id, state="RUNNING")


def terminal_result(task_id="task-1", failure_code=""):
    return blockx_pb2.GetTaskResultResponse(
        task_id=task_id,
        state="FAILED" if failure_code else "SUCCEEDED",
        result=blockx_pb2.TaskResult(
            success=not failure_code,
            execute_result=blockx_pb2.ExecuteResult(
                failure_code=failure_code,
                retryable=False,
            ),
        ),
    )


def terminal_update(task_id="task-1", failure_code=""):
    result = terminal_result(task_id, failure_code)
    return blockx_pb2.TaskUpdate(
        task_id=task_id,
        state=result.state,
        is_terminal=True,
        result=result.result,
    )


class WatchReconnectTest(unittest.TestCase):
    def setUp(self):
        self.deadline = time.monotonic() + 10

    @mock.patch.object(task.time, "sleep", return_value=None)
    @mock.patch.object(task, "get_task_result", return_value=running_result())
    @mock.patch.object(task, "watch_tasks")
    def test_transport_error_rebuilds_watch(self, watch, get_result, _sleep):
        watch.side_effect = [
            stream_error(grpc.StatusCode.UNAVAILABLE),
            iter([terminal_update()]),
        ]

        got = task._wait_with_watch(
            "task-1", "worker:1", self.deadline, 10, None,
        )

        self.assertEqual(got.state, "SUCCEEDED")
        self.assertEqual(watch.call_count, 2)
        get_result.assert_called_once()

    @mock.patch.object(task.time, "sleep", return_value=None)
    @mock.patch.object(task, "get_task_result", return_value=running_result())
    @mock.patch.object(task, "watch_tasks")
    def test_unexpected_eof_rebuilds_watch(self, watch, get_result, _sleep):
        watch.side_effect = [iter([]), iter([terminal_update()])]

        got = task._wait_with_watch(
            "task-1", "worker:1", self.deadline, 10, None,
        )

        self.assertEqual(got.state, "SUCCEEDED")
        self.assertEqual(watch.call_count, 2)
        get_result.assert_called_once()

    @mock.patch.object(task.time, "sleep", return_value=None)
    @mock.patch.object(
        task, "get_task_result",
        return_value=terminal_result(failure_code="WATCH_DISCONNECTED"),
    )
    @mock.patch.object(task, "watch_tasks")
    def test_poll_during_reconnect_can_observe_terminal(self, watch, get_result, sleep):
        watch.return_value = stream_error(grpc.StatusCode.UNAVAILABLE)

        got = task._wait_with_watch(
            "task-1", "worker:1", self.deadline, 10, None,
        )

        self.assertEqual(got.result.execute_result.failure_code, "WATCH_DISCONNECTED")
        self.assertFalse(got.result.execute_result.retryable)
        self.assertEqual(watch.call_count, 1)
        get_result.assert_called_once()
        sleep.assert_not_called()

    @mock.patch.object(task, "get_task_result")
    @mock.patch.object(task, "watch_tasks")
    def test_non_retryable_watch_error_is_not_hidden(self, watch, get_result):
        watch.return_value = stream_error(grpc.StatusCode.PERMISSION_DENIED)

        with self.assertRaises(FakeRpcError):
            task._wait_with_watch(
                "task-1", "worker:1", self.deadline, 10, None,
            )

        get_result.assert_not_called()

    @mock.patch.object(task, "watch_tasks")
    def test_client_deadline_still_bounds_reconnect_loop(self, watch):
        with self.assertRaisesRegex(TimeoutError, "client gave up"):
            task._wait_with_watch(
                "task-1", "worker:1", time.monotonic() - 1, 10, None,
            )
        watch.assert_not_called()


class BackfillWatchDisconnectTest(unittest.TestCase):
    def test_watch_disconnected_is_not_retried_as_a_new_task(self):
        template = SimpleNamespace(for_bundle=lambda *_args, **_kwargs: object())
        failed = SimpleNamespace(
            task_result=SimpleNamespace(
                success=False,
                failure_code="WATCH_DISCONNECTED",
                retryable=False,
            )
        )
        built_task = SimpleNamespace(submit=mock.Mock(return_value=failed))

        with mock.patch.object(
            _backfill.TaskBuilder, "build", return_value=built_task,
        ) as build:
            got = _backfill._run_one(
                42, template, template, None, retry=5, timeout=60,
            )

        self.assertEqual(got[:3], (42, False, "WATCH_DISCONNECTED"))
        build.assert_called_once()
        built_task.submit.assert_called_once_with(timeout=60)


if __name__ == "__main__":
    unittest.main()
