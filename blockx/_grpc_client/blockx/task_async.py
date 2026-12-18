"""Async twin of task.py (grpc.aio) -- used by the backfill submit path.

The same three stages as the sync version: ReserveWorkerSlot -> SubmitTask -> WatchTasks/poll,
with the same backoff and timeout semantics. Only two things differ:
  1. it uses grpc.aio stubs and `await`, with `time.sleep` replaced by `await asyncio.sleep` --
     an in-flight task occupies a coroutine rather than a thread, so concurrency no longer hits
     the container's thread/pid budget;
  2. reserve and "submit + wait for result" are split into two functions (`reserve_slot` /
     `run_on_slot`) so callers can gate reservation alone (see SlotGate in
     blockx/_async_engine.py): reserving a slot is the only action worth throttling, while
     waiting afterwards is just idling.

proto conversion, constants and terminal-state checks are all reused from the sync version
(task.py) so the two cannot drift apart.
"""

import asyncio

import grpc

from blockx._grpc_client import connection
from blockx._grpc_client.blockx.task import (  # reuse the sync definitions, do not restate them
    CLIENT_WAIT_CEILING,
    CLIENT_WAIT_GRACE,
    CLUSTER_BLOCK,
    CLUSTER_BUNDLE,  # noqa: F401  -- re-exported for callers above
    DEFAULT_POLL_INTERVAL,
    DEFAULT_RESERVE_RETRY_INTERVAL,
    DEFAULT_RESERVE_TIMEOUT,
    DEFAULT_TTL_MS,
    RESERVE_RPC_TIMEOUT_S,
    SUBMIT_RETRY_INTERVAL_MAX_S,
    SUBMIT_RETRY_INTERVAL_S,
    SUBMIT_SLOT_ROUNDS,
    SUBMIT_THROTTLE_BUDGET_S,
    WATCH_RETRY_DELAYS_S,
    _COORDINATOR_STUBS,
    _TERMINAL_STATES,
    _adapt_update_to_get_result,
    _maybe_warn_waiting,
    _notice_rewatch,
    _notice_watch_lost,
    _should_rewatch,
    _to_proto_task_input,
    _worker_stub,
    is_rate_limited,
    is_slot_lost,
)

import blockx_pb2          # noqa: E402  (task.py already injected the pb2 path)


class _SlotLost(Exception):
    """Raised when SubmitTask rejected the slot (see is_slot_lost), so the caller can tell that
    apart from anything the wait stage may raise.

    It only ever wraps a submit that did **not** land: taking a fresh slot and submitting the
    same task_id again is safe precisely because the task was never accepted. Once submit
    succeeds, a slot problem can no longer trigger a resubmit.
    """

    def __init__(self, cause: grpc.RpcError):
        self.cause = cause
        super().__init__(str(cause))


class _NullGate:
    """Default gate that neither throttles nor counts (used when the caller passes no gate)."""

    def reserving(self):
        return self

    def running(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


NULL_GATE = _NullGate()


# ---------- coordinator ----------

async def reserve_slot(task_id: str,
                       timeout: float = DEFAULT_RESERVE_TIMEOUT,
                       retry_interval: float = DEFAULT_RESERVE_RETRY_INTERVAL,
                       cluster: str = CLUSTER_BLOCK,
                       gate=None):
    """Get (worker_addr, slot_id) from the coordinator; semantics identical to the sync
    reserve_worker_slot.

    gate: the caller's SlotGate, used for reporting only -- the rate-limit notice quotes its
          in-flight counts so "run fewer things at once" comes with the current number. The gate
          is held *around* this call by submit_and_wait, not acquired in here.

    **Running out of slots is a [temporary] state** (empty slot_id, RESOURCE_EXHAUSTED -- the
    cluster being full or the account's rate window -- or the proxy's per-instance rate limit)
    -> back off and retry forever, unconstrained by `timeout`; only other errors (a coordinator
    actually in trouble) retry within `timeout` and raise when it expires.

    The "still queueing" notice shares one per-cluster throttling state with the sync version
    (_maybe_warn_waiting) -- hundreds of coroutines wait on this path at once, and each shouting
    on its own would flood the output.
    """
    try:
        stub_cls, request_cls = _COORDINATOR_STUBS[cluster]
    except KeyError:
        raise ValueError(
            f"unknown cluster {cluster!r}; expected one of {sorted(_COORDINATOR_STUBS)}"
        )
    stub = stub_cls(connection.coordinator_channel_async())
    deadline = asyncio.get_running_loop().time() + timeout
    last_err = None
    waiting_since = None
    while True:
        transient = False
        transient_detail = ""
        try:
            resp = await stub.ReserveWorkerSlot(request_cls(task_id=task_id),
                                                timeout=RESERVE_RPC_TIMEOUT_S)
            if resp.slot_id:
                return resp
            transient = True  # empty slot_id = no slot for the moment
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.RESOURCE_EXHAUSTED or is_rate_limited(e):
                # Cluster full, account rate window full, or the proxy pacing this instance: all
                # come back on their own and all queue; only the notice's wording differs (see the
                # sync twin). This path is the one that meets the per-instance cap in practice --
                # it is what fans hundreds of coroutines at the coordinator at once.
                transient = True
                transient_detail = e.details() or ""
            else:
                last_err = e
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            last_err = e

        now = asyncio.get_running_loop().time()
        if transient:
            # Out of slots -> back off indefinitely, ignoring the deadline
            if waiting_since is None:
                waiting_since = now
            _maybe_warn_waiting(cluster, now - waiting_since, detail=transient_detail,
                                gate=gate)
        else:
            # Non-transient error -> retry within timeout, then raise
            waiting_since = None
            if now >= deadline:
                if last_err is not None:
                    raise last_err
                raise TimeoutError(f"reserve slot timeout for task {task_id}")
        await asyncio.sleep(retry_interval)


# ---------- worker ----------

async def submit_task(task_input, slot_id: str,
                      rpc_timeout: float = 10.0, slot_worker_addr: str = None,
                      cluster: str = CLUSTER_BLOCK, throttle_budget: float = None):
    """Submit a task to the worker via the proxy (slot_worker_addr goes in a header so the proxy
    routes to that pod).

    cluster picks the worker service; RESOURCE_EXHAUSTED is retried within throttle_budget, same
    contract as the sync submit_task (see its docstring for why submit retries but reserve does
    not).
    """
    stub = _worker_stub(cluster, connection.worker_channel_async())
    req = blockx_pb2.SubmitTaskRequest(task=task_input, slot_id=slot_id)
    budget = SUBMIT_THROTTLE_BUDGET_S if throttle_budget is None else throttle_budget
    loop = asyncio.get_running_loop()
    deadline = loop.time() + budget
    interval = SUBMIT_RETRY_INTERVAL_S
    while True:
        try:
            return await stub.SubmitTask(
                req,
                timeout=rpc_timeout,
                metadata=connection.worker_route_metadata(slot_worker_addr),
            )
        except grpc.RpcError as e:
            if (e.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
                    or loop.time() >= deadline):
                raise
        await asyncio.sleep(interval)
        interval = min(interval * 2, SUBMIT_RETRY_INTERVAL_MAX_S)


async def get_task_result(task_id: str,
                          rpc_timeout: float = 5.0, slot_worker_addr: str = None,
                          cluster: str = CLUSTER_BLOCK):
    stub = _worker_stub(cluster, connection.worker_channel_async())
    return await stub.GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def watch_tasks(task_ids, rpc_timeout: float = None, slot_worker_addr: str = None,
                cluster: str = CLUSTER_BLOCK):
    """Return the server-streaming call (consume it with `async for`; the caller cancels it)."""
    stub = _worker_stub(cluster, connection.worker_channel_async())
    return stub.WatchTasks(
        blockx_pb2.WatchTasksRequest(task_ids=list(task_ids)),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


# ---------- submit + wait for the result ----------

async def run_on_slot(task_input, slot,
                      poll_interval: float = DEFAULT_POLL_INTERVAL,
                      timeout: float = None,
                      use_watch: bool = True,
                      cluster: str = CLUSTER_BLOCK):
    """The two stages after a slot has been won: SubmitTask -> WatchTasks (watched again
    whenever the stream breaks, polling only if the worker keeps refusing the watch).

    timeout: how long the task may run on the worker (seconds) -> TaskInput.task_timeout_ms,
    enforced by the worker; None/<=0 uses the worker default. The client's own wait ceiling is
    derived from it (see CLIENT_WAIT_* in task.py).

    cluster: which worker service the RPCs go to; must be the cluster the slot came from.

    Raises _SlotLost when the submit was rejected because the slot is gone -- submit_and_wait
    turns that into "reserve another slot and try again".
    """
    task_id = task_input.task_id
    if not slot.worker_addr:
        raise RuntimeError(
            f"coordinator returned empty worker_addr for slot {slot.slot_id}, "
            f"task {task_id}; cannot route worker RPCs to the correct pod"
        )
    slot_worker_addr = slot.worker_addr

    task_timeout_ms = int(timeout * 1000) if timeout and timeout > 0 else 0
    client_wait = (timeout + CLIENT_WAIT_GRACE) if timeout and timeout > 0 else CLIENT_WAIT_CEILING

    proto_task = _to_proto_task_input(task_input, task_timeout_ms=task_timeout_ms)
    try:
        await submit_task(proto_task, slot.slot_id, slot_worker_addr=slot_worker_addr,
                          cluster=cluster)
    except grpc.RpcError as e:
        if is_slot_lost(e):
            raise _SlotLost(e)
        raise

    deadline = asyncio.get_running_loop().time() + client_wait

    if use_watch:
        # Same retry rules as the sync version; see WATCH_RETRY_DELAYS_S in task.py.
        failures = 0
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            err, delivered = None, False
            call = watch_tasks([task_id], rpc_timeout=remaining,
                               slot_worker_addr=slot_worker_addr,
                               cluster=cluster)
            try:
                async for upd in call:
                    delivered = True
                    if upd.error:
                        raise RuntimeError(f"task {task_id} unknown to worker: {upd.error}")
                    if upd.is_terminal or upd.state in _TERMINAL_STATES:
                        return _adapt_update_to_get_result(upd)
            except grpc.RpcError as e:
                # Transport errors only; business errors (RuntimeError) propagate to the caller.
                err = e
            finally:
                call.cancel()   # do not leave the stream hanging on an early return or error
                                # (under the coroutine model nobody cleans up for us)
            if delivered:
                failures = 0
            if not _should_rewatch(err):
                break
            if failures >= len(WATCH_RETRY_DELAYS_S):
                _notice_watch_lost(task_id, err)
                break
            delay = WATCH_RETRY_DELAYS_S[failures]
            failures += 1
            _notice_rewatch(task_id, err, delay, failures)
            await asyncio.sleep(delay)

    while True:
        resp = await get_task_result(task_id, slot_worker_addr=slot_worker_addr,
                                     cluster=cluster)
        state = getattr(resp, "state", "")
        if resp.HasField("result") or state in _TERMINAL_STATES:
            return resp
        if asyncio.get_running_loop().time() >= deadline:
            exec_desc = f"{timeout:.0f}s" if timeout and timeout > 0 else "worker default"
            raise TimeoutError(
                f"client gave up after {client_wait:.0f}s waiting for task {task_id} result "
                f"(exec limit={exec_desc}; task may still be terminating on worker)"
            )
        await asyncio.sleep(poll_interval)


async def submit_and_wait(task_input,
                          poll_interval: float = DEFAULT_POLL_INTERVAL,
                          timeout: float = None,
                          ttl_ms: int = DEFAULT_TTL_MS,
                          use_watch: bool = True,
                          cluster: str = CLUSTER_BLOCK,
                          gate=None):
    """All three stages at once: reserve a slot -> submit -> wait for a terminal state (async
    twin of the sync submit_and_wait).

    gate: throttles and counts the **slot reservation** stage only (see _async_engine.SlotGate);
          None = unlimited. Waiting after a slot has been won does not hold the gate, so the
          in-flight count naturally equals "the number of slots the backend can hand out now".
    """
    gate = gate if gate is not None else NULL_GATE
    # Reserve -> submit is retried as a pair: a slot can expire before the submit lands (its TTL
    # runs server-side, and the submit may have queued behind the proxy throttle), and only a
    # fresh slot fixes that. Re-reserving goes through the gate again, so the in-flight accounting
    # stays honest.
    for round_no in range(SUBMIT_SLOT_ROUNDS):
        async with gate.reserving():
            slot = await reserve_slot(task_input.task_id, cluster=cluster, gate=gate)
        try:
            async with gate.running():
                return await run_on_slot(task_input, slot, poll_interval=poll_interval,
                                         timeout=timeout, use_watch=use_watch,
                                         cluster=cluster)
        except _SlotLost as e:
            if round_no == SUBMIT_SLOT_ROUNDS - 1:
                raise e.cause
