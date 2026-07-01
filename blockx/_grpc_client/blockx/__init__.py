"""blockx client dispatcher. real / mock 路由同 blockdb。

新增参数 coordinator_addr / worker_addr，对应文档的两条调用路径：
  - 推荐：通过 Coordinator 拿 worker_addr/slot_id 后再提交
  - 直连：传 worker_addr 跳过 coordinator，自己 RequestTaskSlot
"""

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


def reserve_worker_slot(task_id, coordinator_addr=None, **kwargs):
    return _task().reserve_worker_slot(task_id, coordinator_addr=coordinator_addr,
                                        **kwargs)


def request_task_slot(task_id, ttl_ms=_DEFAULT_TTL_MS, worker_addr=None):
    return _task().request_task_slot(task_id, ttl_ms=ttl_ms, worker_addr=worker_addr)


def submit_task(task_input, slot_id, worker_addr=None, route_worker_addr=None):
    return _task().submit_task(task_input, slot_id, worker_addr=worker_addr,
                                route_worker_addr=route_worker_addr)


def get_task_result(task_id, worker_addr=None, route_worker_addr=None):
    return _task().get_task_result(task_id, worker_addr=worker_addr,
                                    route_worker_addr=route_worker_addr)


def watch_tasks(task_ids, worker_addr=None, rpc_timeout=None, route_worker_addr=None):
    return _task().watch_tasks(task_ids, worker_addr=worker_addr,
                                rpc_timeout=rpc_timeout,
                                route_worker_addr=route_worker_addr)


def submit_and_wait(task_input, poll_interval=None, timeout=None, ttl_ms=None,
                    coordinator_addr=None, worker_addr=None, use_watch=None):
    kwargs = {}
    if poll_interval is not None:
        kwargs["poll_interval"] = poll_interval
    if timeout is not None:
        kwargs["timeout"] = timeout
    if ttl_ms is not None:
        kwargs["ttl_ms"] = ttl_ms
    if coordinator_addr is not None:
        kwargs["coordinator_addr"] = coordinator_addr
    if worker_addr is not None:
        kwargs["worker_addr"] = worker_addr
    if use_watch is not None:
        kwargs["use_watch"] = use_watch
    return _task().submit_and_wait(task_input, **kwargs)
