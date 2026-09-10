"""Block-granularity concurrent backfill runner -- used by Pipeline.update's catch-up phase
(see docs/pipeline-plan.md §3).

Parallel to _backfill.py (bundle granularity, reading the trigger table's S3 copy), except
that here:
  - one `BlockTableCallConfig` task is submitted per height, and the worker reads the source
    data **online** from blockdb at that height (slow, but independent of the S3 copy; used to
    "finish the tail" or to run from 0 when nobody has backfilled);
  - concurrency defaults to 1 = **serial** (hard-coded; it went 10 -> 4 -> 1 over time because
    the per-block path misbehaves at higher concurrency), and a failed block is retried with
    backoff -- the batch path for `retry` attempts, the realtime path for RETRY_BUDGET_S of wall
    clock (see `_retry_delays`); batch submission shares the coroutine engine (_async_engine)
    with the bundle backfill, but with concurrency 1 it effectively runs one block after another;
  - **fail-fast**: if a block still fails after retries, stop and raise `BlockBackfillError`
    (update does not skip -- it reports and stops).

The caller (update) feeds blocks in batches of BATCH (300 by default), so a single run_blocks
call handles one bounded batch; this runner no longer shards on its own.
"""

import asyncio
import time
from contextlib import closing

from blockx._async_engine import map_submit
from blockx._backfill import _fmt_duration, _written_rows
from blockx._call_config import BlockTableCallConfig
from blockx._task import TaskBuilder

DEFAULT_BLOCK_CONCURRENCY = 1
DEFAULT_BLOCK_RETRY = 3          # attempt count -- still what the batch (catch-up) path uses

# The realtime per-block path retries on a **time budget** instead of an attempt count. Its
# failures are dominated by "an upstream this height needs is a few seconds behind": a dependency
# the pipeline cannot express as a `depends` because the function reaches for that table on its
# own (a component looking up a lookup table by id, say). Four attempts fired back to back inside
# one second never outlast that, and the height then fails for good, taking update -- and with it
# the whole instance -- down, only for the scheduler to restart it into the same wall.
RETRY_BUDGET_S = 15 * 60         # keep retrying a height this long before giving up on it
RETRY_BACKOFF_BASE_S = 1         # 1s -> 2s -> 4s -> 8s ...
RETRY_BACKOFF_MAX_S = 30         # ... capped here, so the budget is ~30 attempts, not hundreds
RETRY_QUIET_S = 4                # retries with a shorter wait than this stay silent (see _log_retry)


class BlockBackfillError(RuntimeError):
    """A block task at some height still failed after retries (update semantics: do not skip,
    stop right there)."""

    def __init__(self, height, code, message):
        self.height = height
        self.code = code
        self.message = message
        super().__init__(
            f"block {height} backfill failed (still failing after retries): {code} {message}")


def _build_task(triple, trigger_sources, make_handler):
    """Rebuild the Task on every attempt (fresh task_id) so retries never reuse an id.

    The cluster is derived automatically by Task.submit* from the config type
    (BlockTableCallConfig -> block cluster).
    """
    config = BlockTableCallConfig(block=triple, triggerSources=trigger_sources)
    return TaskBuilder.build(call_config=config, handler=make_handler(triple))


def _judge(result):
    """Task result -> (ok, code, msg, written)."""
    if bool(result.task_result.success):
        return (True, None, "", _written_rows(result))
    code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
    msg = (getattr(result.task_result, "failure_message", "")
           or getattr(result.task_result, "message", "")
           or "")
    return (False, code, msg, 0)


def _retry_delays(retry, budget_s):
    """The retry schedule shared by the sync and async runners: yields how many seconds to wait
    **before** each attempt (0 for the first one).

    Two modes, picked by whether the caller passes a budget:
      - budget_s falsy -> `retry` extra attempts, backing off in between (the batch / catch-up
        path). Those heights are historical, their upstream settled long ago, so a failure is far
        more likely to be a real error and dragging it out only delays the report.
      - budget_s set   -> keep going until that much wall clock has passed since the first
        attempt (the realtime path). The point there is to outlast a slow upstream, so what
        matters is elapsed time, not how many attempts fit inside it.

    Both modes back off: the old schedule was `range(retry + 1)` with no sleep at all, which fired
    every attempt inside the same second and so could only ever survive a failure that had already
    stopped happening.
    """
    yield 0                                    # first attempt, no wait
    deadline = (time.monotonic() + budget_s) if budget_s else None
    delay = RETRY_BACKOFF_BASE_S
    n = 0
    while True:
        if deadline is None:
            n += 1
            if n > retry:
                return
        elif time.monotonic() >= deadline:
            return
        yield delay
        delay = min(delay * 2, RETRY_BACKOFF_MAX_S)


def _log_retry(height, code, msg, elapsed, delay):
    """One line per retry, but only once the waits get long enough to matter (RETRY_QUIET_S).

    A 15 minute budget with no output is indistinguishable from a hang, and the failure code has
    to stay visible throughout -- otherwise a genuinely broken function (a typo in a table name)
    looks exactly like a slow upstream for a quarter of an hour. The first couple of retries stay
    quiet on purpose: the common case, an upstream a few seconds behind, recovers inside them and
    should not print anything alarming.
    """
    if delay < RETRY_QUIET_S:
        return
    detail = f": {msg}" if msg else ""
    print(f"[update] height {height:,} failed ({code}{detail}); retrying for "
          f"{_fmt_duration(elapsed)} so far, next attempt in {delay}s "
          f"(giving up after {int(RETRY_BUDGET_S // 60)} minutes)", flush=True)


# The sync version serves the realtime per-block path (run_one_block), the async one serves
# batched run_blocks. They differ only by await: the realtime path is update's main line and
# runs a single block at a time, so there is no concurrency to gain by moving it onto the
# event loop.
def _run_one_block(triple, trigger_sources, make_handler, retry, timeout, budget_s=None):
    """Submit the block task for a single height, retrying on the schedule `_retry_delays` lays
    out. Returns (height, ok, code, msg, written)."""
    height = triple.get("height")
    last_code, last_msg = "UNKNOWN", ""
    t0 = time.monotonic()
    for delay in _retry_delays(retry, budget_s):
        if delay:
            _log_retry(height, last_code, last_msg, time.monotonic() - t0, delay)
            time.sleep(delay)
        try:
            task = _build_task(triple, trigger_sources, make_handler)
            ok, code, msg, written = _judge(task.submit(timeout=timeout))
            if ok:
                return (height, True, None, "", written)
            last_code, last_msg = code, msg
        except Exception as e:  # noqa: BLE001 -- any exception counts as a failure, keep retrying
            last_code = f"EXC:{type(e).__name__}"
            last_msg = str(e)
    return (height, False, last_code, last_msg, 0)


async def _run_one_block_async(triple, trigger_sources, make_handler, retry, timeout, gate,
                               budget_s=None):
    """Async flavour of _run_one_block (used by batched submission, one coroutine per block)."""
    height = triple.get("height")
    last_code, last_msg = "UNKNOWN", ""
    t0 = time.monotonic()
    for delay in _retry_delays(retry, budget_s):
        if delay:
            _log_retry(height, last_code, last_msg, time.monotonic() - t0, delay)
            await asyncio.sleep(delay)
        try:
            task = _build_task(triple, trigger_sources, make_handler)
            ok, code, msg, written = _judge(
                await task.submit_async(timeout=timeout, gate=gate))
            if ok:
                return (height, True, None, "", written)
            last_code, last_msg = code, msg
        except asyncio.CancelledError:   # a whole-run abort must not be retried as "this block failed"
            raise
        except Exception as e:  # noqa: BLE001 -- any exception counts as a failure, keep retrying
            last_code = f"EXC:{type(e).__name__}"
            last_msg = str(e)
    return (height, False, last_code, last_msg, 0)


def run_blocks(triples, trigger_sources, make_handler, *,
               concurrency=DEFAULT_BLOCK_CONCURRENCY, retry=DEFAULT_BLOCK_RETRY,
               timeout=None, fail_fast=True, abort_if_first_fails=False):
    """Submit a small batch of block tasks concurrently.

    Args:
        triples:         list[{id, height, timestamp}], one task per block (should be a bounded
                         small batch, see the module docstring).
        trigger_sources: the triggerSources shared by the batch (produced by
                         Pipeline._trigger_sources()).
        make_handler:    make_handler(triple) -> ResultHandler; different handlers for an L2 or
                         L1 target, where the L2 handler needs that block's `block` (writes are
                         anchored to the height).
        concurrency:     in-flight limit (default 1 = serial).
        retry:           retries per block (default 3).
        fail_fast:       True (update) = as soon as one block still fails after retries, cancel
                         the rest and raise BlockBackfillError; False (backfill tail) = keep
                         going, collect the failures, return once everything ran.

    Returns:
        (done, failures, written): done = number of successful blocks; failures =
        [(height, code, msg), ...] (always empty when fail_fast=True, since it raises on the
        first failure); written = total rows actually persisted.

    Raises:
        BlockBackfillError: fail_fast=True and some block still failed after retries.
    """
    if not triples:
        return (0, [], 0)
    done = 0
    failures = []
    written_total = 0
    first_height = triples[0].get("height")

    async def _one(t, gate):
        # The first block is a "trial run": if it fails the whole batch aborts
        # (abort_if_first_fails), and a single transient blip must not be mistaken for a
        # config error -- so it always retries on the spot, even when the caller passed
        # retry=0 (which otherwise defers failures to a final retry round).
        r = (max(retry, DEFAULT_BLOCK_RETRY)
             if (abort_if_first_fails and t.get("height") == first_height) else retry)
        return await _run_one_block_async(t, trigger_sources, make_handler, r, timeout, gate)

    # concurrency=1 by default -> one block at a time (the block cluster is meant to be taken
    # slowly, see the module docstring); closing() makes sure a fail_fast raise cancels whatever
    # has not finished yet (see _async_engine.map_submit)
    runs = map_submit(triples, _one, concurrency=concurrency, label="block")
    with closing(runs):
        for height, ok, code, msg, written in runs:
            if not ok and abort_if_first_fails and done == 0 and not failures and len(triples) > 1:
                # Failing on the very first block usually means a config problem, and the next
                # hundreds of blocks would hit the same wall (retrying each time). map_submit
                # runs the first item to completion on its own, so nothing else is submitted yet.
                raise BlockBackfillError(height, code, msg)
            if ok:
                done += 1
                written_total += written
            elif fail_fast:
                raise BlockBackfillError(height, code, msg)
            else:
                failures.append((height, code, msg))
    return (done, failures, written_total)


def run_one_block(triple, trigger_sources, make_handler, *,
                  retry=DEFAULT_BLOCK_RETRY, timeout=None, budget_s=RETRY_BUDGET_S):
    """Submit the block task for a single height (realtime per-block path); if it is still failing
    when the retry budget runs out, raise BlockBackfillError.

    Single-block version with the same semantics as run_blocks: update does not skip, it stops
    on failure. Returns that block's height.

    Raising is deliberate even though it takes the instance down with it. Realtime failing a
    height and exiting is the **self-healing** path: the scheduler restarts update, and update's
    catch-up phase sees that height as a hole and fills it. Swallowing the failure and carrying on
    with the subscription would leave a permanent gap in the target's `_height`, which stalls its
    consensus height and silently hangs every downstream that depends on it. What the budget buys
    is that this only happens after RETRY_BUDGET_S of genuinely trying, not after four attempts in
    the same second.
    """
    height, ok, code, msg, _written = _run_one_block(
        triple, trigger_sources, make_handler, retry, timeout, budget_s)
    if not ok:
        raise BlockBackfillError(height, code, msg)
    return height
