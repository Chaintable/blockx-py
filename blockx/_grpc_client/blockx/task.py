"""Real implementation: slot allocation via the Coordinator + submit/wait via WorkerService.

Every connection goes through the UDS proxy (PROXY_SOCKET_PATH must be set); without it this
raises RuntimeError.

submit_and_wait flow:
  1. CoordinatorService.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
  2. WorkerService.SubmitTask(task=TaskInput, slot_id=...) via proxy
     the proxy routes on the x-blockx-worker-addr header to the pod holding the slot
  3. terminal state: WatchTasks (watched again whenever the stream breaks), GetTaskResult polling
     only when the worker keeps refusing the watch

The DTO -> proto conversion happens here (callers above hold only dataclass DTOs and never
touch pb2).
"""

import os
import sys
import time

import grpc  # noqa: E402
import blockx._grpc_client as grpc_client  # noqa: F401  # injects the pb2 path

import blockx_pb2  # noqa: E402
import blockx_pb2_grpc  # noqa: E402
import coordinator_pb2  # noqa: E402
import coordinator_pb2_grpc  # noqa: E402
import bundle_coordinator_pb2  # noqa: E402
import bundle_coordinator_pb2_grpc  # noqa: E402
import bundle_worker_pb2_grpc  # noqa: E402

from blockx._grpc_client import connection  # noqa: E402

DEFAULT_TTL_MS = 30_000
DEFAULT_POLL_INTERVAL = 1.0
DEFAULT_RESERVE_TIMEOUT = 30.0
DEFAULT_RESERVE_RETRY_INTERVAL = 0.1

# The "still waiting" notice printed while waiting for a slot. Not getting a slot is usually
# normal, not a fault (a full cluster means queueing), but prolonged silence must still reach the
# user: with the cluster saturated the coordinator can answer RESOURCE_EXHAUSTED for minutes, and
# that line is the only clue, so the first one must not come too late.
#
# It must not, however, *diagnose*. A full cluster and blockx throttling the caller look the same
# from here, and a line that blames capacity sends the reader the wrong way. So: report what the
# coordinator actually said, guess only when it said nothing.
# Noise is handled by two rules (hundreds of coroutines queue at once):
#   1. growing interval: the first line waits RESERVE_WARN_FIRST_S, and each printed line doubles
#      the interval up to RESERVE_WARN_MAX_S. A full hour is about 7 lines, not 480.
#   2. globally deduplicated per cluster: the line says "the cluster is full", which is a
#      property of the cluster, not of a task -- however many coroutines wait, only the one
#      that hits the deadline prints.
RESERVE_WARN_FIRST_S = float(os.environ.get("BLOCKX_RESERVE_WARN_S", "60"))
RESERVE_WARN_MAX_S = float(os.environ.get("BLOCKX_RESERVE_WARN_MAX_S", "900"))
# Lower bound on the interval: when first is set to 0 ("tell me immediately") only the first line
# should come early, it must not degrade into printing on every retry -- backoff retries run
# every 0.1s.
RESERVE_WARN_MIN_INTERVAL_S = 1.0

# cluster -> [next time printing is allowed (monotonic), current interval]. The sync and async
# paths share this state, so the clock is always time.monotonic() (not loop.time(), whose epoch
# is not guaranteed to match).
_reserve_warn_state = {}


def _describe_load(gate) -> str:
    """The caller's own in-flight counts, for the rate-limit notice.

    That notice tells the user to run fewer things at once, which is only actionable if they can
    see how many that currently is -- the number is theirs to lower, unlike a full cluster. Reads
    _async_engine.SlotGate's per-stage counters; empty when there is no gate to ask (the serial
    per-block path, or a caller that passed none), so the notice simply omits the sentence.

    The lever is a single number -- "how many at once" -- so the sentence leads with the total in
    flight and keeps the per-stage split behind it. The three stage counts on their own never
    actually spell out the concurrency the user is being asked to lower.
    """
    describe = getattr(gate, "describe", None)
    if describe is None:
        return ""
    try:
        in_flight = sum(int(getattr(gate, name, 0) or 0)
                        for name in ("n_waiting", "n_reserving", "n_running"))
        return f" This run currently has {in_flight} in flight ({describe()})."
    except Exception:  # noqa: BLE001 -- a notice must never be able to break the wait it reports on
        return ""


def _maybe_warn_waiting(cluster: str, waited_s: float,
                        first: float = None, cap: float = None, detail: str = "",
                        gate=None) -> None:
    """Print a globally throttled per-cluster "still waiting" line; callers only report how long
    they have been waiting, plus the status message the coordinator last answered with.

    Four wordings, because "waiting for a slot" has four different causes and telling the user
    the wrong one sends them debugging the wrong thing:
      * `detail` says the proxy is rate-limiting this instance -> say so; it is this run going too
        fast at the coordinator, it clears in milliseconds, and the lever is running less at once.
      * `detail` says the account is being throttled -> say so, and say it clears by itself. The
        run is not broken and nothing needs fixing; it is a rate window, and the only lever the
        user has is running less at once -- so this one also reports how much is in flight right
        now (`gate`, see _describe_load), which is the number that lever moves.
      * `detail` says anything else -> quote it and draw no conclusion; it is the coordinator's
        own account of why, and the SDK has no business paraphrasing it.
      * no `detail` (the coordinator simply returned no slot_id) -> nothing to quote, and "no slot
        free" is a fair reading of an empty answer, so the capacity wording stands.
    """
    first = RESERVE_WARN_FIRST_S if first is None else first
    cap = RESERVE_WARN_MAX_S if cap is None else cap
    if waited_s < first:            # this caller has not waited long enough yet, stay quiet
        return
    now = time.monotonic()
    start = max(first, RESERVE_WARN_MIN_INTERVAL_S)
    due, interval = _reserve_warn_state.get(cluster, (0.0, start))
    if due and now - due > 2 * cap:  # the last notice is ancient history, start over
        due, interval = 0.0, start
    if now < due:
        return
    _reserve_warn_state[cluster] = (now + interval, min(interval * 2, cap))
    stream = sys.stderr
    if detail and _RATE_LIMIT_DETAIL_MARKER in str(detail).lower():
        msg = (f"[reserve] this instance is asking for slots faster than the proxy will pass them "
               f"on (100 requests/s), so reserves on the {cluster} cluster are being paced; "
               f"waited {int(waited_s)}s. Nothing is broken and no slot was lost -- the allowance "
               f"refills every 10ms and the wait keeps retrying.{_describe_load(gate)} If this "
               f"line keeps coming, run fewer things at once.")
    elif detail and _THROTTLE_DETAIL_MARKER in str(detail).lower():
        said = str(detail).replace("\n", " ")[:200]
        msg = (f"[reserve] your account is being rate-limited, so slots on the {cluster} cluster "
               f"are being held back; waited {int(waited_s)}s. The backend says: {said!r}. This "
               f"is a rate window, not a broken run and not missing capacity: it clears by "
               f"itself and the wait keeps retrying until it does.{_describe_load(gate)} To "
               f"finish sooner, run fewer things at once rather than restarting.")
        # ...and because it is a rate window rather than a fault, it goes to stdout. The notebook
        # front end colours by stream, not by content (stderr = red = "error"), and this line
        # already has to insist it is not a broken run -- printing it in red argues the opposite
        # and sends users looking for a failure that is not there.
        stream = sys.stdout
    elif detail:
        said = str(detail).replace("\n", " ")[:200]
        msg = (f"[reserve] still waiting for a slot on the {cluster} cluster, "
               f"{int(waited_s)}s so far. The coordinator keeps rejecting with: {said!r}. "
               f"This is normal queueing, not an error, and it keeps retrying.")
    else:
        msg = (f"[reserve] queueing for a slot: the {cluster} cluster has none free right now, "
               f"waited {int(waited_s)}s. This is normal queueing, not an error, and it keeps "
               f"retrying; if nothing moves for a long time the backend capacity is probably "
               f"saturated and needs scaling up.")
    print(msg, file=stream, flush=True)


# submit's timeout is now "how long the task may run on the worker" (seconds) ->
# TaskInput.task_timeout_ms, enforced by the worker (killed at the deadline, returning TIMED_OUT);
# it is no longer "how long the client waits". The client still needs its own wait ceiling purely
# so a broken proxy/worker cannot hang the SDK forever: the SDK talks to a local UDS proxy, gRPC
# keepalive cannot detect a dead upstream connection, and an app-level deadline is the only
# defence, so waiting cannot be unbounded.
#   - with an execution limit T: the client waits T + GRACE -- room for the worker to kill the
#     task, emit the terminal state and get it through the proxy, so the worker's TIMED_OUT wins
#     over the client timeout (otherwise there is no clean failure result, just an ugly
#     TimeoutError).
#   - without one (task_timeout_ms=0 uses the worker default): wait as long as the worker may let
#     a task run, WORKER_MAX_TASK_S + GRACE. A shorter ceiling gives up on a task that is still
#     running, and every caller treats that as a failure and submits the same work again while
#     the first copy is still going. A worker that is actually gone breaks the watch stream and fails the
#     result poll, which raises at once; this ceiling is not what catches it.
CLIENT_WAIT_GRACE = 30.0
WORKER_MAX_TASK_S = 8 * 3600          # the worker's maxTaskTimeoutMs in the current deployment
CLIENT_WAIT_CEILING = float(os.environ.get("BLOCKX_TASK_CLIENT_WAIT_CEILING",
                                           str(WORKER_MAX_TASK_S + CLIENT_WAIT_GRACE)))

# One ReserveWorkerSlot call. The coordinator answers in milliseconds; without a deadline a wedged
# proxy left the call -- and the backfill or realtime loop behind it -- blocked forever with no
# output, and the "retry other errors within timeout" logic below never got a chance to run.
RESERVE_RPC_TIMEOUT_S = 10.0

# The proxy throttles the account's rate on **ReserveWorkerSlot only**: coordinator_server.go and
# bundle_coordinator_server.go call IsThrottled, the worker servers do not. GetTaskResult /
# WatchTasks were never throttled either, so a task already accepted always gets its result read
# back. The rejection is RESOURCE_EXHAUSTED with "throttled for <compute|read|write> operation on
# service <blockx_worker|blockx_bundle_worker|blockdb_*>".
#
# **Both things a reserve can be rejected for are waited out, not reported.** The account limit is
# a sliding window (so much per N minutes), so the allowance comes back on its own exactly like a
# slot does when a task finishes -- from the client's side there is nothing to decide, only how
# long to wait, and stopping the user's run would be wrong for both. Hence: one retry policy for
# every RESOURCE_EXHAUSTED here, back off indefinitely, and never raise.
#
# is_usage_throttled therefore does **not** steer control flow. It only picks the wording of the
# waiting notice, so the user can tell "my account is being rate-limited, it will clear" from "the
# cluster is full" instead of reading one line that guesses at capacity for both.
#
# Only the status message tells them apart, per the agreement with the server side: usage control
# answers "throttled for <op> operation on service <svc>", capacity answers with slot wording.
# Match on the throttle marker rather than on the slot one, so anything unrecognised (an older
# backend, a reworded capacity message) keeps the previous queueing behaviour.
_THROTTLE_DETAIL_MARKER = "throttled for "

# A *third* thing a reserve can be rejected for, and the only one that is not RESOURCE_EXHAUSTED:
# since emulator fb00476 the proxy also caps ReserveWorkerSlot at 100 requests/s per instance
# (`rate.NewLimiter(100, 500)`, so 500 may go at once and then 100/s), answering
# `FAILED_PRECONDITION: rate limit exceeded`. It is a **per-instance, per-second** cap that refills
# in 10ms, unrelated to the account's paid rate window above -- this one is about how hard this one
# notebook is hammering the coordinator right now.
#
# It queues like the other two: the rejection happens in the proxy before anything is reserved, so
# nothing was taken and nothing leaked, and the allowance is back in milliseconds. What it must
# **not** do is fall through to the generic error path, where FAILED_PRECONDITION means "this slot
# is dead" (is_slot_lost) -- hence matching on the message, not the code.
_RATE_LIMIT_DETAIL_MARKER = "rate limit exceeded"


def is_rate_limited(err) -> bool:
    """Whether *err* is the proxy's per-instance rate limit (see _RATE_LIMIT_DETAIL_MARKER),
    rather than any of the other things FAILED_PRECONDITION carries."""
    return (isinstance(err, grpc.RpcError)
            and err.code() == grpc.StatusCode.FAILED_PRECONDITION
            and _RATE_LIMIT_DETAIL_MARKER in (err.details() or "").lower())


# Reserve retries indefinitely (nothing is held yet, see reserve_worker_slot). Submit cannot do
# that: a slot is already held by then and it has a server-side TTL, so backing off forever would
# just burn the slot's lifetime and then fail on an expired slot. Submit therefore retries within
# a budget; if the slot expires anyway the worker answers FAILED_PRECONDITION and submit_and_wait
# takes a fresh slot (SUBMIT_SLOT_ROUNDS) instead of failing the task.
SUBMIT_THROTTLE_BUDGET_S = float(os.environ.get("BLOCKX_SUBMIT_THROTTLE_BUDGET_S", "30"))
SUBMIT_RETRY_INTERVAL_S = 0.2
SUBMIT_RETRY_INTERVAL_MAX_S = 2.0
# How many times submit_and_wait reserves a fresh slot after the held one turned out to be dead.
SUBMIT_SLOT_ROUNDS = 3

_TERMINAL_STATES = {"SUCCEEDED", "FAILED"}


def is_usage_throttled(err) -> bool:
    """Whether a RESOURCE_EXHAUSTED is the account's rate limit rather than a full cluster
    (see _THROTTLE_DETAIL_MARKER). Everything else, including a RESOURCE_EXHAUSTED whose message
    is not recognised, is treated as capacity.

    Used for **wording only** here -- both cases wait, see the comment on _THROTTLE_DETAIL_MARKER.
    Elsewhere it does decide: `_pipeline._retry_read` has two policies to choose between (seconds
    for a blip, minutes for a rate window), and this is what tells them apart. Both callers match
    the same marker, so a reworded backend message is one fix, not two.
    """
    return (isinstance(err, grpc.RpcError)
            and err.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
            and _THROTTLE_DETAIL_MARKER in (err.details() or "").lower())


# ---------- proto helpers ----------

def _to_proto_task_input(dto, task_timeout_ms: int = 0) -> "blockx_pb2.TaskInput":
    fcc = blockx_pb2.FunctionCallConfig(
        type=getattr(dto.function_call_config, "type", "") or "",
        config=getattr(dto.function_call_config, "config", b"") or b"",
    )
    rh = blockx_pb2.ResultHandler(
        type=getattr(dto.result_handler, "type", "") or "",
        config=getattr(dto.result_handler, "config", b"") or b"",
    )
    return blockx_pb2.TaskInput(
        task_id=dto.task_id,
        function_call_config=fcc,
        result_handler=rh,
        task_timeout_ms=int(task_timeout_ms or 0),  # 0 = worker default
    )


# ---------- coordinator ----------

# Both stages are split by cluster, and both splits work the same way: the block and bundle
# deployments expose the *same* request/response messages under *different* gRPC service
# identities, so only the method path differs. The proxy sits on a single UDS and routes on that
# path, which is why one coordinator_channel() / worker_channel() suffices and picking a stub is
# picking a cluster.
#
#   stage        block                              bundle
#   reserve      coordinator.v1.CoordinatorService  bundlecoordinator.v1.BundleCoordinatorService
#   submit/wait  worker.v1.WorkerService            bundleworker.v1.BundleWorkerService
#
# Each worker registers exactly one of the two services and does **not** fall back to the other, so sending bundle traffic to worker.v1 gets UNIMPLEMENTED -- the cluster has to be
# carried all the way down to the worker RPCs, not just to the reserve stage.
# x-blockx-worker-addr still selects the individual pod; the method path decides which pool that
# address belongs to.
CLUSTER_BLOCK = "block"
CLUSTER_BUNDLE = "bundle"
_COORDINATOR_STUBS = {
    CLUSTER_BLOCK: (coordinator_pb2_grpc.CoordinatorServiceStub,
                    coordinator_pb2.ReserveWorkerSlotRequest),
    CLUSTER_BUNDLE: (bundle_coordinator_pb2_grpc.BundleCoordinatorServiceStub,
                     bundle_coordinator_pb2.ReserveWorkerSlotRequest),
}
# Only the stub differs here, not the messages: bundleworker.v1 reuses the worker.v1 messages
# (it imports them), so every request below is still built from blockx_pb2.
_WORKER_STUBS = {
    CLUSTER_BLOCK: blockx_pb2_grpc.WorkerServiceStub,
    CLUSTER_BUNDLE: bundle_worker_pb2_grpc.BundleWorkerServiceStub,
}


def _worker_stub(cluster: str, channel):
    """Pick the worker stub for a cluster (see _WORKER_STUBS)."""
    try:
        stub_cls = _WORKER_STUBS[cluster]
    except KeyError:
        raise ValueError(
            f"unknown cluster {cluster!r}; expected one of {sorted(_WORKER_STUBS)}"
        )
    return stub_cls(channel)


def reserve_worker_slot(task_id: str,
                        timeout: float = DEFAULT_RESERVE_TIMEOUT,
                        retry_interval: float = DEFAULT_RESERVE_RETRY_INTERVAL,
                        cluster: str = CLUSTER_BLOCK):
    """Get (worker_addr, slot_id) from the coordinator.

    **Running out of slots is a [temporary] state** -- running tasks finish and release slots --
    and the coordinator expresses it two ways: an empty `slot_id`, or `RESOURCE_EXHAUSTED`
    (observed: once saturated, the Nth call returns that status directly). Both are **retried
    with backoff indefinitely, unconstrained by `timeout`** (so a backfill's reserve never fails
    just because slots are momentarily scarce, however long the task or the whole backfill runs).
    Only **other errors** (a coordinator actually in trouble) retry within `timeout` and raise
    once it expires.

    The account's rate limit arrives the same way (RESOURCE_EXHAUSTED, from the proxy) and is
    **also** temporary -- it is a sliding window, so the allowance returns on its own -- so it
    takes the same indefinite backoff and never raises. So does the proxy's per-instance
    100 requests/s cap, which arrives as `FAILED_PRECONDITION: rate limit exceeded` and refills in
    10ms (see is_rate_limited). The three only differ in what the waiting notice says.

    While waiting for a slot, a "still queueing" line is printed (throttling rules in
    _maybe_warn_waiting) so that "infinite backoff" does not look like a hang.

    cluster: CLUSTER_BLOCK uses CoordinatorService, CLUSTER_BUNDLE uses
             BundleCoordinatorService (the proxy splits by gRPC method path to the matching
             cluster).
    """
    try:
        stub_cls, request_cls = _COORDINATOR_STUBS[cluster]
    except KeyError:
        raise ValueError(
            f"unknown cluster {cluster!r}; expected one of {sorted(_COORDINATOR_STUBS)}"
        )
    stub = stub_cls(connection.coordinator_channel())
    deadline = time.monotonic() + timeout
    last_err = None
    waiting_since = None
    while True:
        transient = False
        transient_detail = ""
        try:
            resp = stub.ReserveWorkerSlot(request_cls(task_id=task_id),
                                          timeout=RESERVE_RPC_TIMEOUT_S)
            if resp.slot_id:
                return resp
            transient = True  # empty slot_id = no slot for the moment
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.RESOURCE_EXHAUSTED or is_rate_limited(e):
                # The cluster is full, the account's rate window is, or the proxy is pacing this
                # instance; all three come back on their own, so all three queue. Only the
                # notice's wording tells them apart.
                transient = True
                transient_detail = e.details() or ""
            else:
                last_err = e
        except Exception as e:  # noqa: BLE001
            last_err = e

        if transient:
            # Out of slots -> back off indefinitely, ignoring the deadline
            now = time.monotonic()
            if waiting_since is None:
                waiting_since = now
            _maybe_warn_waiting(cluster, now - waiting_since, detail=transient_detail)
        else:
            # Non-transient error -> retry within timeout, then raise
            waiting_since = None
            if time.monotonic() >= deadline:
                if last_err is not None:
                    raise last_err
                raise TimeoutError(f"reserve slot timeout for task {task_id}")
        time.sleep(retry_interval)


# ---------- worker ----------

def is_slot_lost(err) -> bool:
    """Whether a worker error means "this slot is gone".

    blockx maps ErrInvalidSlot -- slotId not found, slot not in ALLOCATED state, slotId bound to
    a different taskId -- to FAILED_PRECONDITION. Resubmitting on the same slot can never
    succeed after that; only reserving a new one can.

    The proxy's rate limit shares that code but means the opposite (the call never reached the
    worker and the slot is untouched), so it is excluded. Today it cannot actually appear here --
    the proxy limits ReserveWorkerSlot, not SubmitTask -- but "throw the slot away" is an
    expensive thing to get wrong if that ever changes.
    """
    return (isinstance(err, grpc.RpcError)
            and err.code() == grpc.StatusCode.FAILED_PRECONDITION
            and not is_rate_limited(err))


def submit_task(task_input, slot_id: str,
                rpc_timeout: float = 10.0, slot_worker_addr: str = None,
                cluster: str = CLUSTER_BLOCK, throttle_budget: float = None):
    """Submit a task to the worker via the proxy.

    slot_worker_addr: the slot.worker_addr returned by the coordinator (the in-cluster address of
                      the pod holding the slot), forwarded in the x-blockx-worker-addr header so
                      the proxy routes there.
    cluster: which worker service to call (see _WORKER_STUBS).

    RESOURCE_EXHAUSTED (the worker having no executable slot) is retried with backoff for
    throttle_budget seconds -- a slot is already held, so failing the task outright on a transient
    rejection would waste it. The account rate limit is no longer among the possibilities here:
    the proxy stopped throttling SubmitTask (see the comment on _THROTTLE_DETAIL_MARKER), so
    whatever reaches this point is the backend's own, and a blockx-side rejection is an ordinary
    task failure for the caller to collect.

    Everything else, including the FAILED_PRECONDITION that says the slot died while queueing,
    propagates to the caller (submit_and_wait re-reserves).
    """
    stub = _worker_stub(cluster, connection.worker_channel())
    proto_task = task_input if not hasattr(task_input, "function_call_config") or \
        isinstance(task_input, blockx_pb2.TaskInput) else _to_proto_task_input(task_input)
    req = blockx_pb2.SubmitTaskRequest(task=proto_task, slot_id=slot_id)
    budget = SUBMIT_THROTTLE_BUDGET_S if throttle_budget is None else throttle_budget
    deadline = time.monotonic() + budget
    interval = SUBMIT_RETRY_INTERVAL_S
    while True:
        try:
            return stub.SubmitTask(
                req,
                timeout=rpc_timeout,
                metadata=connection.worker_route_metadata(slot_worker_addr),
            )
        except grpc.RpcError as e:
            if (e.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
                    or time.monotonic() >= deadline):
                raise
        time.sleep(interval)
        interval = min(interval * 2, SUBMIT_RETRY_INTERVAL_MAX_S)


def get_task_result(task_id: str,
                    rpc_timeout: float = 5.0, slot_worker_addr: str = None,
                    cluster: str = CLUSTER_BLOCK):
    stub = _worker_stub(cluster, connection.worker_channel())
    return stub.GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def watch_tasks(task_ids, rpc_timeout: float = None, slot_worker_addr: str = None,
                cluster: str = CLUSTER_BLOCK):
    stub = _worker_stub(cluster, connection.worker_channel())
    req = blockx_pb2.WatchTasksRequest(task_ids=list(task_ids))
    return stub.WatchTasks(
        req, timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


# ---------- keeping the watch alive ----------
#
# A watch stream breaking is routine, not a fault: the worker's mTLS port closes every connection
# once it reaches its maximum age (GOAWAY, then a 5-minute grace), so any task that runs longer
# than that loses its stream at some point, and so does every other task watched over the same
# connection. Server restarts close streams too.
#
# The worker stops a running task that has had no watch for watchDisconnectGraceMs (120s in
# production) and fails it WATCH_DISCONNECTED. Polling GetTaskResult does not reset that timer --
# only a new WatchTasks does -- so after a break the client must watch again, and do it well
# inside the grace period. These delays add up to ~24s.
WATCH_RETRY_DELAYS_S = (0.5, 1.0, 2.0, 4.0, 8.0, 8.0)

# Codes after which watching again cannot help: the worker does not offer WatchTasks, or the
# client's own wait has run out (the poll below then raises the usual TimeoutError).
_WATCH_FINAL_CODES = (grpc.StatusCode.UNIMPLEMENTED, grpc.StatusCode.DEADLINE_EXCEEDED)


def _should_rewatch(err) -> bool:
    """err is the RpcError that ended the stream, or None if it closed without a terminal update."""
    return err is None or err.code() not in _WATCH_FINAL_CODES


def _describe_watch_break(err) -> str:
    """The original gRPC error, kept in the notice so a break can be traced to its cause
    (e.g. `received prior goaway ... max_age` is a connection rotation)."""
    if err is None:
        return "the stream closed before the task finished"
    code = err.code()
    details = (err.details() or "").replace("\n", " ")[:300]
    return f"{getattr(code, 'name', code)}: {details}"


def _notice_rewatch(task_id: str, err, delay: float, attempt: int) -> None:
    # stdout: the task keeps running and nothing is lost, so this must not read as an error
    # (the notebook front end paints stderr red).
    print(f"[task] the watch on task {task_id} broke ({_describe_watch_break(err)}); watching it "
          f"again in {delay:g}s (attempt {attempt}/{len(WATCH_RETRY_DELAYS_S)}). The task keeps "
          f"running on the worker meanwhile.", flush=True)


def _notice_watch_lost(task_id: str, err) -> None:
    print(f"[task] could not watch task {task_id} again after {len(WATCH_RETRY_DELAYS_S)} "
          f"attempts (last error: {_describe_watch_break(err)}); polling for its result instead. "
          f"The worker stops a task nobody watches for 120s, so it may end as WATCH_DISCONNECTED.",
          file=sys.stderr, flush=True)


# ---------- high-level submit_and_wait ----------

def submit_and_wait(task_input,
                    poll_interval: float = DEFAULT_POLL_INTERVAL,
                    timeout: float = None,
                    ttl_ms: int = DEFAULT_TTL_MS,
                    use_watch: bool = True,
                    cluster: str = CLUSTER_BLOCK):
    """Three stages: Coordinator.ReserveWorkerSlot -> Worker.SubmitTask -> Watch/Poll.

    Every connection goes through the UDS proxy (PROXY_SOCKET_PATH must be set).
    The proxy routes worker RPCs to the pod holding the slot via the x-blockx-worker-addr header.

    timeout: how long the task may run on the worker (seconds) -> TaskInput.task_timeout_ms,
    enforced by the worker; None/<=0 uses the worker default. The client wait is derived from it
    (see CLIENT_WAIT_*) and not exposed separately.

    cluster: which backend cluster runs the task (CLUSTER_BLOCK / CLUSTER_BUNDLE). It selects the
    coordinator service for ReserveWorkerSlot *and* the worker service for the submit/wait stage;
    within that cluster, slot.worker_addr still selects the individual pod.
    """
    task_id = task_input.task_id

    # timeout = execution limit (seconds) -> the wire's task_timeout_ms (ms); None/<=0 -> 0 = worker default.
    task_timeout_ms = int(timeout * 1000) if timeout and timeout > 0 else 0
    # Client wait fallback: T+grace when there is an execution limit, else the ceiling (see the constants).
    client_wait = (timeout + CLIENT_WAIT_GRACE) if timeout and timeout > 0 else CLIENT_WAIT_CEILING

    proto_task = _to_proto_task_input(task_input, task_timeout_ms=task_timeout_ms)

    # Reserve -> submit, retried as a pair: a slot can die between the two stages (its TTL runs
    # server-side and SubmitTask may have spent time queueing behind the proxy throttle), and the
    # only cure for a dead slot is a fresh one.
    for round_no in range(SUBMIT_SLOT_ROUNDS):
        # Reserving a slot is control-plane overhead, so it keeps its own DEFAULT_RESERVE_TIMEOUT
        # rather than reusing the execution limit.
        slot = reserve_worker_slot(task_id, cluster=cluster)
        if not slot.worker_addr:
            raise RuntimeError(
                f"coordinator returned empty worker_addr for slot {slot.slot_id}, "
                f"task {task_id}; cannot route worker RPCs to the correct pod"
            )
        slot_id = slot.slot_id
        # slot.worker_addr is the in-cluster address of the pod holding the slot; it is forwarded
        # to the proxy in the x-blockx-worker-addr header so the proxy connects to that pod
        # directly (an ELB round-robin to another pod would trigger FAILED_PRECONDITION "slot not
        # in ALLOCATED state").
        slot_worker_addr = slot.worker_addr
        try:
            submit_task(proto_task, slot_id, slot_worker_addr=slot_worker_addr,
                        cluster=cluster)
            break
        except grpc.RpcError as e:
            if not is_slot_lost(e) or round_no == SUBMIT_SLOT_ROUNDS - 1:
                raise

    deadline = time.monotonic() + client_wait

    if use_watch:
        failures = 0  # consecutive watches that broke before delivering anything
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            err, delivered = None, False
            try:
                for upd in watch_tasks([task_id], rpc_timeout=remaining,
                                        slot_worker_addr=slot_worker_addr,
                                        cluster=cluster):
                    delivered = True
                    if upd.error:
                        raise RuntimeError(f"task {task_id} unknown to worker: {upd.error}")
                    if upd.is_terminal or upd.state in _TERMINAL_STATES:
                        return _adapt_update_to_get_result(upd)
            except grpc.RpcError as e:
                # Transport errors only; business errors (RuntimeError) propagate to the caller.
                err = e
            # Every watch opens with a snapshot of the task, so a stream that delivered one was
            # healthy until it broke: a long task survives any number of connection rotations,
            # and only a worker that keeps refusing the watch exhausts the retries.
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
            time.sleep(delay)

    while True:
        resp = get_task_result(task_id, slot_worker_addr=slot_worker_addr,
                               cluster=cluster)
        state = getattr(resp, "state", "")
        if resp.HasField("result") or state in _TERMINAL_STATES:
            return resp
        if time.monotonic() >= deadline:
            exec_desc = f"{timeout:.0f}s" if timeout and timeout > 0 else "worker default"
            raise TimeoutError(
                f"client gave up after {client_wait:.0f}s waiting for task {task_id} result "
                f"(exec limit={exec_desc}; task may still be terminating on worker)"
            )
        time.sleep(poll_interval)


def _adapt_update_to_get_result(upd) -> "blockx_pb2.GetTaskResultResponse":
    """Wrap a TaskUpdate in a GetTaskResultResponse so callers deal with one shape only."""
    resp = blockx_pb2.GetTaskResultResponse(
        task_id=upd.task_id,
        state=upd.state,
    )
    if upd.HasField("result"):
        resp.result.CopyFrom(upd.result)
    return resp
