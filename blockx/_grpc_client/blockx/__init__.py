"""blockx client dispatcher. real / mock 路由同 blockdb。"""

import importlib as _importlib

from blockx._grpc_client import mode as _mode
from blockx._grpc_client.blockx import task_mock as _mock_task

_real_task = None
_real_task_async = None
_DEFAULT_TTL_MS = 30_000


def _task():
    global _real_task
    if _mode.is_mock():
        return _mock_task
    if _real_task is None:
        _real_task = _importlib.import_module("blockx._grpc_client.blockx.task")
    return _real_task


def _task_async():
    """real 模式下的 grpc.aio 实现（mock 模式没有异步分支，见 submit_and_wait_async）。"""
    global _real_task_async
    if _real_task_async is None:
        _real_task_async = _importlib.import_module(
            "blockx._grpc_client.blockx.task_async")
    return _real_task_async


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


async def submit_and_wait_async(task_input, poll_interval=None, timeout=None,
                                ttl_ms=None, use_watch=None, cluster=None, gate=None):
    """submit_and_wait 的异步版（回填提交路径用；见 blockx/_grpc_client/blockx/task_async.py）。

    mock 模式没有单独的异步实现 —— mock 是纯内存、瞬时返回，直接调同步版即可（不会阻塞
    事件循环），这样离线测试不用维护两份假实现。
    """
    if _mode.is_mock():
        kwargs = {}
        if timeout is not None:
            kwargs["timeout"] = timeout
        if cluster is not None:
            kwargs["cluster"] = cluster
        return _mock_task.submit_and_wait(task_input, **kwargs)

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
    if gate is not None:
        kwargs["gate"] = gate
    return await _task_async().submit_and_wait(task_input, **kwargs)
