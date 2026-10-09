"""Saying which submit failed, and why, when a blockx RPC gives up.

Task.submit used to let grpc's own error through:

    <_InactiveRpcError of RPC that terminated with:
        status = StatusCode.FAILED_PRECONDITION
        details = "slot not in ALLOCATED state"

which says nothing about which task or table, nor that the SDK had already retried. So the two
submit entry points re-raise a failed RPC as `BlockxRpcError`: prefixed with the cluster and target
table, and for the failures the SDK knows the cause of, the cause. Backfills, which collect
failures rather than raise them, record it as `RPC:<STATUS>` with this one-line message instead of
`EXC:_InactiveRpcError` and grpc's multi-line repr (see `failure_of`).

Only the message changes. `BlockxRpcError` is a `grpc.RpcError` whose `code()` / `details()` are the
original's, so everything matching on the status (the retry logic here, the pipeline's read
retries) behaves as before; the original stays reachable as `__cause__`.

What can still reach the caller of a submit, and why (blockx/_grpc_client/blockx/task.py):
  - reserving a slot never raises on RESOURCE_EXHAUSTED or the proxy's rate limit -- it waits;
  - RESOURCE_EXHAUSTED from SubmitTask after BLOCKX_SUBMIT_THROTTLE_BUDGET_S of retries;
  - FAILED_PRECONDITION from SubmitTask once SUBMIT_SLOT_ROUNDS fresh slots have all died;
  - transport failures (UNAVAILABLE, DEADLINE_EXCEEDED) after the channel's own retries.
"""

import functools
import inspect

import grpc


class BlockxRpcError(grpc.RpcError):
    """A failed blockx call, explained. `code()` / `details()` are the underlying RPC's."""

    def __init__(self, message: str, cause: grpc.RpcError, summary: str):
        super().__init__(message)
        self.cause = cause
        self.summary = summary  # the message without its "which call" prefix, for backfill lists

    def code(self):
        return self.cause.code()

    def details(self):
        return self.cause.details()

    def __str__(self):
        return self.args[0]


def _status(err) -> str:
    code = err.code()
    details = " ".join((err.details() or "").split())  # one line: some servers wrap theirs
    return f"{code.name if code else 'UNKNOWN'}: {details}".rstrip(": ")


def _reason(err):
    """The plain-words cause of a submit failure, or None when there is nothing to add."""
    # Imported here, as the client itself is: loading the RPC layer is deferred until first use.
    from blockx._grpc_client.blockx import task as _task
    code = err.code()
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        if _task.is_usage_throttled(err):
            return ("this account has used up its allowance for now; it comes back on its own, "
                    "so rerun later or call less often")
        return (f"a slot was reserved, but the worker had no free executor to run it on for "
                f"{_task.SUBMIT_THROTTLE_BUDGET_S:.0f}s (BLOCKX_SUBMIT_THROTTLE_BUDGET_S); the "
                f"cluster is saturated. Rerun later")
    if code == grpc.StatusCode.FAILED_PRECONDITION and _task.is_slot_lost(err):
        return (f"the reserved slot was gone by the time the task was submitted, "
                f"{_task.SUBMIT_SLOT_ROUNDS} times in a row; the cluster is overloaded or "
                f"restarting. Rerun later")
    if code == grpc.StatusCode.FAILED_PRECONDITION and _task.is_rate_limited(err):
        return ("the proxy's limit of 100 calls per second per instance turned this away; "
                "submit from fewer threads at once")
    if code == grpc.StatusCode.UNAVAILABLE:
        return "the blockx service could not be reached even after retrying; usually brief, rerun"
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        return "the blockx service did not answer in time; rerun"
    if code == grpc.StatusCode.INVALID_ARGUMENT:
        return ("the server rejected the task as invalid (for example a timeout above the "
                "worker's 8h ceiling); see the message")
    return None


def explain(err, where: str) -> BlockxRpcError:
    reason = _reason(err)
    summary = f"{reason} [{_status(err)}]" if reason else _status(err)
    return BlockxRpcError(f"{where} failed: {summary}", err, summary)


def _where(api: str, task, cluster) -> str:
    if cluster is None:
        try:
            from blockx._task import _route_cluster  # the same choice submit itself made
            cluster = _route_cluster(task.call_config, task.handler)
        except Exception:  # noqa: BLE001 -- naming the cluster is a nicety, never a new failure
            cluster = None
    parts = [f"cluster={cluster}"] if cluster else []
    target = getattr(getattr(task, "handler", None), "target", None)
    if target:
        parts.append(f"target={target}")
    return f"{api} ({', '.join(parts)})" if parts else api


def explained_submit(api: str):
    """Decorate Task.submit / submit_async: a failed RPC becomes a BlockxRpcError naming them."""
    def decorate(fn):
        if inspect.iscoroutinefunction(fn):
            @functools.wraps(fn)
            async def wrapper(self, *args, **kwargs):
                try:
                    return await fn(self, *args, **kwargs)
                except BlockxRpcError:
                    raise
                except grpc.RpcError as err:
                    raise explain(err, _where(api, self, kwargs.get("cluster"))) from err
        else:
            @functools.wraps(fn)
            def wrapper(self, *args, **kwargs):
                try:
                    return fn(self, *args, **kwargs)
                except BlockxRpcError:
                    raise
                except grpc.RpcError as err:
                    raise explain(err, _where(api, self, kwargs.get("cluster"))) from err
        return wrapper
    return decorate


def failure_of(exc):
    """(code, message) for a submit that raised, as backfills record it.

    A failed RPC is grouped by its status, `RPC:<STATUS>`, with a one-line message; anything else
    stays `EXC:<type>` as before.
    """
    if isinstance(exc, BlockxRpcError):
        return f"RPC:{exc.code().name}", exc.summary
    if isinstance(exc, grpc.RpcError):
        code = exc.code()
        return f"RPC:{code.name if code else 'UNKNOWN'}", explain(exc, "").summary
    return f"EXC:{type(exc).__name__}", str(exc)
