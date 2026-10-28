"""Batched submission engine: one in-flight task occupies one **coroutine**, not a thread.

One thread per in-flight task would hit the runtime's thread/pid budget (about 150-200 in a small
notebook container, beyond which you get `RuntimeError: can't start new thread`) -- a number with
nothing to do with how many slots the backend can hand out. Coroutines have no such budget.

**Who decides concurrency:** when no slot can be reserved the coordinator returns
`RESOURCE_EXHAUSTED` (or an empty slot_id) and the SDK keeps backing off and retrying (see
task_async.reserve_slot). So the in-flight count = the number of slots the backend can currently
hand out; it rises and falls with backend scaling, up to MAX_IN_FLIGHT (see below).

**Why there is still a hard ceiling (MAX_IN_FLIGHT):** the proxy opens its own connection to the
worker for every in-flight task (no reuse), so one file descriptor per task on each side. When the
backend has slots to spare, an unbounded run exhausts the proxy's fd limit and every submit fails
with `too many open files`.

**Why SlotGate is still needed:** without the thread ceiling, thousands of coroutines would
reserve at once -- each retrying every 0.1s, so a few thousand of them means tens of thousands
of QPS against the coordinator, i.e. DDoS-ing ourselves. So **slot reservation alone** gets a gate: at most N coroutines reserve at
once, and each is released as soon as it wins a slot. Waiting after that does not hold the
gate -- it just idles and consumes nothing.

**Thread usage is constant**: one event-loop thread (this module, reused process-wide) plus the
few internal threads grpc.aio keeps, regardless of backfill size or concurrency.
"""

import asyncio
import os
import queue
import threading
from concurrent.futures import ThreadPoolExecutor

# Upper bound on coroutines reserving a slot at the same time. This is not a concurrency limit
# (a coroutine is released once it wins a slot), it just keeps backoff retries from swamping the
# coordinator. 8 x one retry per 0.1s = 80 QPS, which is small; and when slots are plentiful a
# reservation costs one RTT (~ms over UDS), so 8 lanes ramp to a thousand in flight in a bit
# over a second.
RESERVE_GATE = max(1, int(os.environ.get("BLOCKX_RESERVE_GATE", "8")))

# Upper bound on coroutines that **exist** at once (not an in-flight limit) -- purely a memory
# guard: spreading tens of thousands of bundles at once would cost hundreds of MB in coroutine
# objects alone. Most of them just queue in front of the gate at ~1-2KB each. The default is far
# above the backend's total slot count, so it never becomes the bottleneck; an explicit
# concurrency wins (see map_submit).
SPAWN_WINDOW = max(1, int(os.environ.get("BLOCKX_SPAWN_WINDOW", "4096")))

# Hard upper bound on in-flight tasks per map_submit call, applied on top of everything else (an
# explicit concurrency above it is clamped too): each in-flight task holds a proxy-to-worker
# connection, see the module docstring.
MAX_IN_FLIGHT = max(1, int(os.environ.get("BLOCKX_MAX_IN_FLIGHT", "500")))

STALL_WARN_S = 300       # report the per-stage counts if nothing completes for this long (a stall must not be silent)

# Default thread pool of the event loop (asyncio occasionally needs it, e.g. for getaddrinfo).
# A fixed handful of threads, independent of concurrency -- the backfill path no longer makes
# blocking calls (the backend resolves bundle files, the SDK talks to neither Glue nor S3).
BLOCKING_THREADS = max(1, int(os.environ.get("BLOCKX_BLOCKING_THREADS", "4")))


class _Reserving:
    """The "reserving a slot" section of the gate: holds a permit, and only within this section."""

    def __init__(self, gate):
        self._gate = gate

    async def __aenter__(self):
        self._gate.n_waiting += 1
        try:
            await self._gate.semaphore().acquire()
        finally:
            self._gate.n_waiting -= 1
        self._gate.n_reserving += 1
        return self

    async def __aexit__(self, *exc):
        self._gate.n_reserving -= 1
        self._gate.semaphore().release()
        return False


class _Running:
    """The "submitted, awaiting result" section of the gate: counts only, holds no permit."""

    def __init__(self, gate):
        self._gate = gate

    async def __aenter__(self):
        self._gate.n_running += 1
        return self

    async def __aexit__(self, *exc):
        self._gate.n_running -= 1
        return False


class SlotGate:
    """Limits how many coroutines reserve a slot at once, and tracks how many are in each stage
    (for reporting during a stall).

    Passed to Task.submit_async(gate=...): `reserving()` wraps slot reservation, `running()`
    wraps the post-submit wait. The three counters together are the number of live coroutines.
    """

    def __init__(self, size: int = RESERVE_GATE):
        self._size = max(1, int(size))
        self._sem = None          # created inside the loop: before 3.10 Semaphore binds a loop at construction
        self.n_waiting = 0        # queued, waiting to reserve a slot
        self.n_reserving = 0      # reserving right now (backing off here when the backend has no slot)
        self.n_running = 0        # submitted, waiting for the worker's result

    def semaphore(self):
        if self._sem is None:
            self._sem = asyncio.Semaphore(self._size)
        return self._sem

    def reserving(self):
        return _Reserving(self)

    def running(self):
        return _Running(self)

    def describe(self) -> str:
        return (f"{self.n_waiting} waiting to reserve, {self.n_reserving} reserving, "
                f"{self.n_running} submitted and running")


class _LoopThread:
    """The one event-loop thread in the process (daemon, alive for the whole process).

    This keeps every public entry point an ordinary synchronous function: `pipe.backfill(...)`
    needs no await and user notebooks need no changes, with async living only inside the SDK.
    A permanent loop has another benefit: the aio channel is bound to it, so connections are
    reused across backfills.
    """

    _instance = None
    _lock = threading.Lock()

    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self.executor = ThreadPoolExecutor(
            max_workers=BLOCKING_THREADS, thread_name_prefix="blockx-blocking")
        self.loop.set_default_executor(self.executor)
        self.thread = threading.Thread(
            target=self._run, name="blockx-aio", daemon=True)
        self.thread.start()

    def _run(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    @classmethod
    def get(cls) -> "_LoopThread":
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance

    def run(self, coro):
        """Run a coroutine on the loop, blocking the calling thread until it produces a result."""
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result()

    def spawn(self, coro):
        """Run a coroutine on the loop and return a concurrent.futures.Future (cancellable)."""
        return asyncio.run_coroutine_threadsafe(coro, self.loop)


async def _drive(items, run_one, gate, out, window):
    """Spread the coroutines out and push results into the out queue in completion order (runs on
    the event-loop thread)."""
    pending = set()

    def _done(task):
        pending.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        out.put(("err", exc) if exc is not None else ("ok", task.result()))

    try:
        for item in items:
            while len(pending) >= window:   # caps "coroutines alive at once" only, see SPAWN_WINDOW
                await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            task = asyncio.ensure_future(run_one(item, gate))
            pending.add(task)
            task.add_done_callback(_done)
        while pending:
            await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
    finally:
        # Caller broke out early or something raised -> cancel whatever has not finished
        # (coroutines really can be cancelled; threads cannot)
        for task in list(pending):
            task.cancel()


def map_submit(items, run_one, *, concurrency=None, label="task",
               reserve_gate=RESERVE_GATE):
    """Run `run_one(item, gate)` (a coroutine function) concurrently, yielding results in
    [completion order].

    An ordinary synchronous generator: internally the work goes to the resident event-loop thread
    and results come back through a queue to the **calling thread**, so progress printing, failure
    printing and summary accumulation all happen at one point in the calling thread -- no
    concurrency safety to think about.

    Args:
        items:       the items to process.
        run_one:     `async def run_one(item, gate) -> result`; it must absorb business
                     exceptions itself, anything it raises is re-raised on the calling thread
                     (aborting the whole run).
        concurrency: upper bound on coroutines alive at once. None = SPAWN_WINDOW (a memory guard,
                     not a concurrency limit); real concurrency is decided by backend slots, see
                     the module docstring. Either way it is clamped to MAX_IN_FLIGHT.
        reserve_gate: how many coroutines may reserve a slot at once, see RESERVE_GATE.

    Wrap this generator in contextlib.closing when the caller may break out or raise, so the
    cleanup path (cancelling every in-flight coroutine) is reached.
    """
    items = list(items)
    if not items:
        return

    engine = _LoopThread.get()
    gate = SlotGate(reserve_gate)
    window = max(1, int(concurrency)) if concurrency else SPAWN_WINDOW
    window = min(window, MAX_IN_FLIGHT)

    # The first item runs alone before the rest are spread out: callers treat it as a "trial run"
    # (a config error aborts everything, see abort_if_first_fails), and since nothing else has
    # been submitted yet, stopping there is as cheap as it gets.
    yield engine.run(run_one(items[0], gate))
    rest = items[1:]
    if not rest:
        return

    out = queue.Queue()
    future = engine.spawn(_drive(rest, run_one, gate, out, window))
    try:
        done = 0
        while done < len(rest):
            try:   # wait with a timeout: report the per-stage counts on a stall instead of hanging silently
                kind, payload = out.get(timeout=STALL_WARN_S)
            except queue.Empty:
                print(f"[{label}] ⚠ nothing has completed for {STALL_WARN_S // 60} minutes"
                      f" ({done}/{len(rest)} done). Currently: {gate.describe()}",
                      flush=True)
                continue
            if kind == "err":
                raise payload
            done += 1
            yield payload
    finally:
        future.cancel()
