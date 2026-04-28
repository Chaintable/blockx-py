"""blockx client dispatcher. real / mock 路由同 blockdb。"""

import importlib as _importlib

from blockx._grpc_client import mode as _mode
from blockx._grpc_client.blockx import task_mock as _mock_task

_real_task = None
_DEFAULT_TTL_MS = 30_000


def _task():
    global _real_task
    if _mode.is_mock():
        return _mock_task
    if _real_task is None:
        _real_task = _importlib.import_module("blockx._grpc_client.blockx.task")
    return _real_task


def request_task_slot(task_id, ttl_ms=_DEFAULT_TTL_MS):
    return _task().request_task_slot(task_id, ttl_ms)


def submit_task(task_input, slot_id):
    return _task().submit_task(task_input, slot_id)


def get_task_result(task_id):
    return _task().get_task_result(task_id)


def submit_and_wait(task_input, poll_interval=None, timeout=None, ttl_ms=None):
    kwargs = {}
    if poll_interval is not None:
        kwargs["poll_interval"] = poll_interval
    if timeout is not None:
        kwargs["timeout"] = timeout
    if ttl_ms is not None:
        kwargs["ttl_ms"] = ttl_ms
    return _task().submit_and_wait(task_input, **kwargs)
