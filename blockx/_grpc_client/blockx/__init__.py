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


def reserve_worker_slot(task_id, **kwargs):
    return _task().reserve_worker_slot(task_id, **kwargs)


def submit_task(task_input, slot_id, slot_worker_addr=None):
    return _task().submit_task(task_input, slot_id, slot_worker_addr=slot_worker_addr)


def get_task_result(task_id, slot_worker_addr=None):
    return _task().get_task_result(task_id, slot_worker_addr=slot_worker_addr)


def watch_tasks(task_ids, rpc_timeout=None, slot_worker_addr=None):
    return _task().watch_tasks(task_ids, rpc_timeout=rpc_timeout,
                                slot_worker_addr=slot_worker_addr)


def submit_and_wait(task_input, poll_interval=None, timeout=None, ttl_ms=None,
                    use_watch=None, cluster=None):
    kwargs = {}
    if poll_interval is not None:
        kwargs["poll_interval"] = poll_interval
    if timeout is not None:
        kwargs["timeout"] = timeout
    if ttl_ms is not None:
        kwargs["ttl_ms"] = ttl_ms
    if use_watch is not None:
        kwargs["use_watch"] = use_watch
    if cluster is not None:
        kwargs["cluster"] = cluster
    return _task().submit_and_wait(task_input, **kwargs)
