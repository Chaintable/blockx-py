"""Adaptive concurrency for the per-block path -- how many block tasks may be in flight at once
(see docs/pipeline-plan.md §9).

The per-block path went 10 -> 4 -> 1 in flight over time (#66, #69) because the worker's writes
into the target hit blockdb's `async queue ... memory limit exceeded`. Serial is plenty on a slow
chain (eth: 12s a block, ~0.4s a task) and hopeless on a fast one (0.2s a block): update then
falls further behind forever, without an error. So the number is no longer fixed; it follows the
chain:

    in flight = clamp(ceil(SPEED_FACTOR x task latency / block interval), 1, MAX_CONCURRENCY)

  - **SPEED_FACTOR = 2**: run at about twice the block rate -- enough to catch up, not so much
    that blockdb pays for speed nobody needs.
  - **A slow chain stays at 1 and is not rate-limited**: 2 x 0.4s / 12s rounds up to 1, which is
    exactly today's serial behaviour. Only a chain that needs more than one in flight to keep up
    gets more.
  - **MAX_CONCURRENCY = 8** to start with: measured throughput grows about linearly up to 16 and
    the per-task latency starts climbing from there (2026-09-23, dev token_transfer.eth).

**Backlog boost**: the formula sizes for the chain's own block rate, but realtime can be handed
far more than that -- an upstream writing a long range block by block emits an event per block
(hood: ~100 a second against 10 a second of chain). While the caller reports a backlog
(`set_boost(True)`), the limit jumps straight to the ceiling instead of waiting for the formula.

**Backpressure** on top of the formula: a block task that failed because blockdb's write queue is
full halves the ceiling (never below 1); every quiet minute afterwards gives one back, up to the
formula's value again. The write-queue quota is per table and shared by every writer, so a
backfill running into the same table can trigger this even when update alone would be fine.

What this class does **not** do:
  - it makes no RPC. The block interval comes from a probe the owner calls (`refresh_interval`,
    from its own thread -- the probe scans `chain.block`, which must not block the event loop);
  - it retries nothing -- the caller still owns the retry schedule, it only reports each attempt
    through `record`.
"""

import asyncio
import math
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime

MAX_CONCURRENCY = max(1, int(os.environ.get("BLOCKX_BLOCK_MAX_CONCURRENCY", "8")))
SPEED_FACTOR = float(os.environ.get("BLOCKX_BLOCK_SPEED_FACTOR", "2"))
INTERVAL_REFRESH_S = 10 * 60     # the block interval barely moves; re-probe this often
RECOMPUTE_S = 30                 # re-derive the formula's target at most this often (no flapping on every sample)
LATENCY_ALPHA = 0.2              # EWMA weight of the newest task latency
PRESSURE_COOLDOWN_S = 10         # a burst of write-queue failures from the tasks already in flight halves once, not once per task
RECOVER_EVERY_S = 60             # after backpressure, give one back per quiet minute


def is_write_queue_full(message) -> bool:
    """Whether a block task failed because blockdb's async write queue is over its byte quota.

    Matched on the message rather than a code: by the time it reaches the SDK it is a task failure
    carrying the worker's error text (`... ResourceExhausted desc = async queue bucket memory
    limit exceeded`), and RESOURCE_EXHAUSTED on its own is shared with the account quota, which
    must not be mistaken for this.
    """
    text = (message or "").lower()
    return "async queue" in text and "limit exceeded" in text


def _to_epoch_s(value) -> float:
    """A `block_timestamp` as epoch seconds: an RFC3339 string ("2026-09-23T08:57:47Z", what
    `chain.block` returns today) or a number already."""
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace("Z", "+00:00")
    # fromisoformat on 3.8-3.10 only takes 3 or 6 fractional digits; normalise to 6
    if "." in text:
        head, _, rest = text.partition(".")
        digits = ""
        while rest and rest[0].isdigit():
            digits, rest = digits + rest[0], rest[1:]
        text = f"{head}.{(digits + '000000')[:6]}{rest}"
    return datetime.fromisoformat(text).timestamp()


def block_interval_from_triples(triples):
    """Seconds per block over a run of `{height, timestamp}` triples, or None if it cannot tell.

    Deliberately total span / total heights rather than a median of neighbouring gaps: timestamps
    come at one-second resolution, so on a 0.2s chain most neighbours are 0s apart and a median
    would say "no time at all". Over ~200 blocks the rounding shrinks to a few percent.
    """
    points = sorted((int(t["height"]), _to_epoch_s(t["timestamp"])) for t in triples
                    if t.get("timestamp") not in (None, ""))
    if len(points) < 2:
        return None
    (h0, t0), (h1, t1) = points[0], points[-1]
    if h1 <= h0 or t1 <= t0:
        return None
    return (t1 - t0) / (h1 - h0)


class BlockPacer:
    """How many block tasks may be in flight right now, and a coroutine gate that enforces it.

    Usage (one pacer per pipeline run, shared by every block of that run):

        pacer = BlockPacer(interval_probe=lambda: ...seconds per block...)
        pacer.refresh_interval()                  # from the owner's thread, not the event loop
        ...
        async with pacer.slot():                  # on the event loop
            t0 = time.monotonic()
            ok, code, msg = await submit(...)
        pacer.record(time.monotonic() - t0, ok, msg)

    Until both a block interval and a first latency are known the limit is 1 -- today's serial
    behaviour, so a failing probe degrades to exactly what ran before.
    """

    def __init__(self, interval_probe=None, *, max_concurrency=MAX_CONCURRENCY,
                 factor=SPEED_FACTOR, clock=time.monotonic):
        self._probe = interval_probe
        self._max = max(1, int(max_concurrency))
        self._factor = float(factor)
        self._clock = clock
        self._lock = threading.Lock()   # record() runs on the loop, refresh_interval() on the owner's thread

        self.interval_s = None          # seconds per block, from the probe
        self.latency_s = None           # EWMA of one task attempt, submit to result
        self._interval_at = None        # when the interval was last probed
        self._target = 1                # the formula's value, re-derived every RECOMPUTE_S
        self._target_at = None
        self._ceiling = self._max       # lowered by backpressure, raised back one step per quiet minute
        self._pressure_at = None        # last time a write-queue failure halved the ceiling
        self._recovered_at = None       # last time the ceiling was raised back by one

        self._boost = False             # the caller has a backlog: run at the ceiling (see set_boost)
        self._in_flight = 0
        self._cond = None               # asyncio.Condition, created on the loop that first uses it

    # ---- the number ----
    @property
    def limit(self) -> int:
        """How many tasks may be in flight right now."""
        with self._lock:
            return self._limit_locked()

    def _limit_locked(self) -> int:
        want = self._max if self._boost else self._target
        return max(1, min(want, self._ceiling))

    def set_boost(self, on: bool):
        """Report whether the caller has a backlog: while it does, run at the ceiling (still
        under backpressure), since the chain's block rate says nothing about how much is queued."""
        with self._lock:
            self._boost = bool(on)

    def refresh_interval(self, *, force=False):
        """Re-probe the block interval if it is stale (or `force`). Call it from the owner's thread
        -- the probe is a blocking scan. A failing or empty probe keeps the previous value (or
        None, which pins the limit at 1)."""
        now = self._clock()
        with self._lock:
            fresh = (self._interval_at is not None
                     and now - self._interval_at < INTERVAL_REFRESH_S)
        if self._probe is None or (fresh and not force):
            return self.interval_s
        try:
            interval = self._probe()
        except Exception:  # noqa: BLE001 -- pacing is advisory: keep the last value, do not fail the run
            interval = None
        with self._lock:
            self._interval_at = now
            if interval and interval > 0:
                self.interval_s = float(interval)
                self._target_at = None          # re-derive with the new interval on the next record
        return self.interval_s

    def record(self, latency_s, ok=True, message=""):
        """Report one finished task attempt: its wall time and, when it failed, why."""
        now = self._clock()
        with self._lock:
            if latency_s is not None and latency_s >= 0:
                self.latency_s = (latency_s if self.latency_s is None else
                                  LATENCY_ALPHA * latency_s + (1 - LATENCY_ALPHA) * self.latency_s)
            if not ok and is_write_queue_full(message):
                if self._pressure_at is None or now - self._pressure_at >= PRESSURE_COOLDOWN_S:
                    current = self._limit_locked()
                    self._ceiling = max(1, current // 2)
                    self._pressure_at = now
                    self._recovered_at = now
            elif (self._ceiling < self._max and self._pressure_at is not None
                  and now - self._pressure_at >= RECOVER_EVERY_S
                  and now - self._recovered_at >= RECOVER_EVERY_S):
                self._ceiling += 1
                self._recovered_at = now
            if self._target_at is None or now - self._target_at >= RECOMPUTE_S:
                self._target = self._formula()
                self._target_at = now

    def _formula(self) -> int:
        """ceil(factor x latency / interval), clamped to [1, max]; 1 while either is unknown."""
        if not self.interval_s or self.latency_s is None:
            return 1
        # the epsilon keeps float noise from rounding up a whole extra task: 2 x 0.4 / 0.2 is
        # 4.000000000000001, which must stay 4
        need = math.ceil(self._factor * self.latency_s / self.interval_s - 1e-9)
        return max(1, min(self._max, need))

    def describe(self) -> str:
        """One line for progress output: the limit and what it was derived from."""
        with self._lock:
            limit = self._limit_locked()
            parts = [f"{limit} in flight (max {self._max}{', backlog boost' if self._boost else ''})"]
            if self.interval_s:
                parts.append(f"a block every {self.interval_s:.2f}s")
            if self.latency_s is not None:
                parts.append(f"a task takes {self.latency_s:.2f}s")
            if self._ceiling < self._max and self._pressure_at is not None:
                parts.append(f"held at {self._ceiling} by blockdb write-queue backpressure")
        return ", ".join(parts)

    # ---- the gate ----
    def _condition(self):
        if self._cond is None:
            self._cond = asyncio.Condition()   # created on the loop: before 3.10 it binds one at construction
        return self._cond

    @asynccontextmanager
    async def slot(self):
        """Hold one in-flight place for the duration of the block. Waits while the limit is used
        up; a limit that shrinks takes effect as tasks finish, nothing already running is
        cancelled."""
        cond = self._condition()
        async with cond:
            await cond.wait_for(lambda: self._in_flight < self.limit)
            self._in_flight += 1
        try:
            yield
        finally:
            async with cond:
                self._in_flight -= 1
                cond.notify_all()   # the limit may also have grown meanwhile: let every waiter re-check

    @property
    def in_flight(self) -> int:
        return self._in_flight

    @property
    def max_concurrency(self) -> int:
        """The hard ceiling -- what a caller sizes its own window of live coroutines by."""
        return self._max
