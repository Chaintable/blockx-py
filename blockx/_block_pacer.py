"""Adaptive concurrency for the per-block path -- how many block tasks may be in flight at once
(see docs/pipeline-plan.md §9).

The per-block path went 10 -> 4 -> 1 in flight over time (#66, #69) because the worker's writes
into the target hit blockdb's `async queue ... memory limit exceeded`. The number is no longer
fixed: a **target speed** is picked from how old the blocks are, and the in-flight count is
whatever it takes to reach it at the measured task latency:

    target speed (blocks/s):
      block within RECENT_AGE_S (24h) of now:  max(RECENT_FACTOR (3) / block interval, RECENT_MIN_RATE (2/s))
      older block:                             OLD_FACTOR (2) / block interval
    in flight = clamp(ceil(target speed x task latency), 1, MAX_CONCURRENCY)

  - eth (12s blocks): recent 2 blocks/s -> 2 in flight; older 0.17/s -> 1, i.e. serial and not
    slowed down (serial alone does ~1.7/s).
  - hood (0.1s blocks): recent 30 blocks/s -> ~17 in flight at 0.55s a task; older 20/s -> ~11.
  - Realtime is always recent (Subscribe only replays the last hour), so a realtime backlog is
    worked at the recent speed too.
  - **MAX_CONCURRENCY = 32**: measured 2026-09-29 on prod with no failure up to 64 in flight
    (hood 41 blocks/s at 32, eth ~450 rows a block 22 blocks/s at 32); task latency starts
    climbing past 16, so 32 leaves room for hood's 30/s without going to the edge.
  - Block age does not change task latency (0.5h and 30 days old measured the same), so the 24h
    line is a product rule -- recent data first -- not a storage tier.

**Backpressure** on top: a block task that failed because blockdb's write queue is full halves
the ceiling (never below 1); every quiet minute afterwards gives one back. The write-queue quota
is per table and shared by every writer, so a backfill running into the same table can trigger
this even when update alone would be fine.

What this class does **not** do:
  - it makes no RPC. The block interval comes from a probe the owner calls (`refresh_interval`,
    from its own thread -- the probe scans `chain.block`, which must not block the event loop);
  - it retries nothing -- the caller still owns the retry schedule, it only reports each attempt
    through `record`;
  - it never slows a serial run down: the count is only ever rounded up to 1, there is no rate
    cap below what one block at a time achieves.
"""

import asyncio
import math
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime

MAX_CONCURRENCY = max(1, int(os.environ.get("BLOCKX_BLOCK_MAX_CONCURRENCY", "32")))
RECENT_AGE_S = 24 * 3600         # blocks younger than this get the recent speed
RECENT_FACTOR = 3.0              # recent speed: this many times the block rate ...
RECENT_MIN_RATE = 2.0            # ... but never under this many blocks a second (one every 0.5s)
OLD_FACTOR = float(os.environ.get("BLOCKX_BLOCK_SPEED_FACTOR", "2"))   # older blocks: this many times the block rate
SPEED_FACTOR = OLD_FACTOR        # kept for callers of the old name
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

    Until a first latency is known the limit is 1; without a block interval, recent blocks still
    aim at RECENT_MIN_RATE and older ones stay serial -- a failing probe degrades to what ran
    before.
    """

    def __init__(self, interval_probe=None, *, max_concurrency=MAX_CONCURRENCY,
                 factor=OLD_FACTOR, clock=time.monotonic):
        self._probe = interval_probe
        self._max = max(1, int(max_concurrency))
        self._factor = float(factor)     # the older-block multiple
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

        self._age_s = None              # age of the blocks being worked (None = recent), see set_age
        self._in_flight = 0
        self._cond = None               # asyncio.Condition, created on the loop that first uses it

    # ---- the number ----
    @property
    def limit(self) -> int:
        """How many tasks may be in flight right now."""
        with self._lock:
            return self._limit_locked()

    def _limit_locked(self) -> int:
        return max(1, min(self._target, self._ceiling))

    @staticmethod
    def _recent(age_s) -> bool:
        return age_s is None or age_s <= RECENT_AGE_S

    def set_age(self, age_s):
        """Tell the pacer how old the blocks being worked are (seconds; None = recent). Switching
        between recent and older takes effect at once rather than at the next recompute."""
        with self._lock:
            if self._recent(age_s) != self._recent(self._age_s):
                self._age_s = age_s
                self._target = self._formula()
                # before the first latency the formula can only say 1: leave the recompute open
                # so the first sample sets the real number, instead of pinning 1 for RECOMPUTE_S
                self._target_at = self._clock() if self.latency_s is not None else None
            else:
                self._age_s = age_s

    def rate_for(self, age_s=None):
        """Target speed in blocks/s for blocks of this age, or None when it cannot tell (block
        interval unknown and the blocks are older than RECENT_AGE_S)."""
        interval = self.interval_s
        if self._recent(age_s):
            return max(RECENT_FACTOR / interval, RECENT_MIN_RATE) if interval else RECENT_MIN_RATE
        return self._factor / interval if interval else None

    def limit_for(self, age_s=None) -> int:
        """In-flight count that reaches `rate_for(age_s)` at the measured latency, under the
        current ceiling (1 while the latency or speed is unknown)."""
        with self._lock:
            need = self._need(self.rate_for(age_s))
            return max(1, min(need, self._ceiling))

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
        """The target in-flight count for the current block age (see set_age)."""
        return self._need(self.rate_for(self._age_s))

    def _need(self, rate) -> int:
        """ceil(rate x latency), clamped to [1, max]; 1 while either is unknown."""
        if rate is None or self.latency_s is None:
            return 1
        # the epsilon keeps float noise from rounding up a whole extra task: 20 x 0.4 is
        # 8.000000000000002, which must stay 8
        need = math.ceil(rate * self.latency_s - 1e-9)
        return max(1, min(self._max, need))

    def describe(self) -> str:
        """One line for progress output: the limit and what it was derived from."""
        with self._lock:
            limit = self._limit_locked()
            rate = self.rate_for(self._age_s)
            parts = [f"{limit} in flight (max {self._max})"]
            if rate:
                parts.append(f"aiming at {rate:.1f} blocks/s "
                             f"({'last 24h' if self._recent(self._age_s) else 'older than 24h'})")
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
