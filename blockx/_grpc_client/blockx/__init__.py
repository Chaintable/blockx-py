"""blockx client dispatcher. real / mock routing works the same way as in blockdb."""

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
    """The grpc.aio implementation used in real mode (mock has no async branch, see
    submit_and_wait_async)."""
    global _real_task_async
    if _real_task_async is None:
        _real_task_async = _importlib.import_module(
            "blockx._grpc_client.blockx.task_async")
    return _real_task_async


# Explicit parameters rather than **kwargs: a caller still passing a removed argument (e.g. the old
# coordinator_addr) gets the TypeError here at the entry point, not from deep inside the impl.
def reserve_worker_slot(task_id, timeout=None, retry_interval=None, cluster=None):
    kwargs = {}
    if timeout is not None:
        kwargs["timeout"] = timeout
    if retry_interval is not None:
        kwargs["retry_interval"] = retry_interval
    if cluster is not None:
        kwargs["cluster"] = cluster
    return _task().reserve_worker_slot(task_id, **kwargs)


# cluster picks the worker service (block -> worker.v1, bundle -> bundleworker.v1) and must match
# the cluster the slot was reserved from; None keeps the callee's default (block).
def submit_task(task_input, slot_id, slot_worker_addr=None, cluster=None):
    kwargs = {} if cluster is None else {"cluster": cluster}
    return _task().submit_task(task_input, slot_id, slot_worker_addr=slot_worker_addr,
                               **kwargs)


def get_task_result(task_id, slot_worker_addr=None, cluster=None):
    kwargs = {} if cluster is None else {"cluster": cluster}
    return _task().get_task_result(task_id, slot_worker_addr=slot_worker_addr, **kwargs)


def watch_tasks(task_ids, rpc_timeout=None, slot_worker_addr=None, cluster=None):
    kwargs = {} if cluster is None else {"cluster": cluster}
    return _task().watch_tasks(task_ids, rpc_timeout=rpc_timeout,
                                slot_worker_addr=slot_worker_addr, **kwargs)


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
    """Async flavour of submit_and_wait (used by the backfill submit path; see
    blockx/_grpc_client/blockx/task_async.py).

    Mock mode has no separate async implementation -- the mock is pure in-memory and returns
    immediately, so calling the sync version is fine (it never blocks the event loop) and
    offline tests do not have to maintain two fake implementations.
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
