"""Block-granularity concurrent backfill runner -- used by Pipeline.update's catch-up phase
(see docs/pipeline-plan.md §3).

Parallel to _backfill.py (bundle granularity, reading the trigger table's S3 copy), except
that here:
  - one `BlockCallConfig` task is submitted per height, and the worker reads the source
    data **online** from blockdb at that height (slow, but independent of the S3 copy; used to
    "finish the tail" or to run from 0 when nobody has backfilled);
  - concurrency defaults to 1 = **serial** (it went 10 -> 4 -> 1 over time because the
    worker's writes filled blockdb's async write queue). update passes a `BlockPacer` instead,
    which keeps a slow chain at 1 and opens up only as far as a fast chain needs (see
    _block_pacer); backfill's tail stays serial. A failed block is retried with
    backoff -- for RETRY_BUDGET_S of wall clock on both of update's phases, by attempt count on
    backfill's tail sweep (see `_retry_delays`); batch submission shares the coroutine engine
    (_async_engine) with the bundle backfill, but with concurrency 1 it effectively runs one
    block after another;
  - **fail-fast**: if a block still fails after retries, stop and raise `BlockBackfillError`
    (update does not skip -- it reports and stops).

The caller (update) feeds blocks in batches of BATCH (300 by default), so a single run_blocks
call handles one bounded batch; this runner no longer shards on its own.
"""

import asyncio
import time
from contextlib import closing

from blockx._async_engine import map_submit
from blockx._backfill import CALLS_ALREADY_RAN, _fmt_duration, _written_rows
from blockx._block_pacer import is_write_queue_full
from blockx._call_config import BlockCallConfig
from blockx._errors import failure_of
from blockx._failure_codes import meaning, one_line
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

# A failure the worker marks as not retryable, with a code that means "this function / this config
# / this data", gets a much shorter budget. Spending the full RETRY_BUDGET_S on it meant a typo in a
# function showed up as fifteen minutes of retries before the error was reported. It is three
# minutes rather than zero because the case the long budget exists for -- the function itself
# reading a table it did not declare, which is a little behind -- also comes back as CALL_FAILED,
# and should still get a fair chance to recover in place before the instance is taken down.
# Both conditions are required: the codes alone are too coarse (an executor lost mid-call is also
# CALL_FAILED, marked retryable), and the flag alone is too broad (WATCH_DISCONNECTED is marked not
# retryable although a resubmit fixes it).
DETERMINISTIC_CODES = frozenset({
    "CALL_FAILED", "PLUGIN_FAILED",
    "BUILDER_INVALID_CONFIG", "BUILDER_DATA_INVALID", "BUNDLE_HASH_INVALID",
})
DETERMINISTIC_BUDGET_S = 3 * 60

# A height failing because blockdb's async write queue for the target is full is not counted
# against the budget on update's phases: the queue drains on its own, and giving up takes the
# instance down only for the restart to run straight back into the same queue. Past the budget the
# height keeps retrying at the capped backoff for as long as that is the failure.
WRITE_QUEUE_FULL_TAG = "[blockdb write queue full: async queue limit exceeded]"

# Realtime: once the subscription announces a block's height again with another block (a reorg,
# or a flip back to an earlier block), the older block is not retried and its failure does not
# raise. Retrying it would hold the place the newer block is waiting for, a reorged-out block
# cannot succeed anyway, and if it did it would overwrite the newer one. The newer block runs as
# a task of its own, and its failure still raises. An attempt already running is let finish: the
# SDK cannot cancel a task on the server, so not waiting for it would only hide its write.
REPLACED = "REPLACED"
REPLACED_POLL_S = 1   # how often a retry's backoff wait checks whether its block was replaced


class BlockBackfillError(RuntimeError):
    """A block task at some height still failed after retries (update semantics: do not skip,
    stop right there)."""

    def __init__(self, height, code, message):
        self.height = height
        self.code = code
        self.message = message
        explained = meaning(code, message)
        super().__init__(
            f"block {height} backfill failed (still failing after retries): {code} {message}"
            + (f" -- {code}: {explained}" if explained else ""))


def _build_task(triple, trigger_sources, make_handler):
    """Rebuild the Task on every attempt (fresh task_id) so retries never reuse an id.

    The cluster is derived automatically by Task.submit* from the config type
    (BlockCallConfig -> block cluster).

    `triple` is {id, height, timestamp} -- BlockCallConfig.block_id takes the id string,
    not the triple itself.
    """
    config = BlockCallConfig(block_id=triple["id"], sources=trigger_sources)
    return TaskBuilder.build(call_config=config, handler=make_handler(triple))


def _judge(result):
    """Task result -> (ok, code, msg, written, deterministic).

    `deterministic` is True when another attempt is not expected to go differently (see
    DETERMINISTIC_CODES). A result that does not say whether it is retryable counts as retryable,
    which is how every failure was treated before the flag was read.
    """
    if bool(result.task_result.success):
        return (True, None, "", _written_rows(result), False)
    code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
    full = (getattr(result.task_result, "failure_message", "")
            or getattr(result.task_result, "message", ""))
    msg = one_line(full)
    if is_write_queue_full(full):
        # The worker's text runs long and the marker sits near its end, so cutting it to one line
        # can drop it; tag the short message so the pacer and the retry loop still see it.
        if not is_write_queue_full(msg):
            msg = one_line(f"{WRITE_QUEUE_FULL_TAG} {full}")
        return (False, code, msg, 0, False)
    retryable = bool(getattr(result.task_result, "retryable", True))
    return (False, code, msg, 0, (not retryable) and code in DETERMINISTIC_CODES)


class _Deterministic:
    """Cuts a time-budget retry short once the failures are the deterministic kind.

    Tracks when the current run of deterministic failures began; any other kind of failure resets
    it, since the height is then failing for a reason a retry may well fix.
    """

    def __init__(self, budget_s):
        self._on = bool(budget_s)       # attempt-count mode keeps its own small count
        self._since = None

    def give_up(self, deterministic, now) -> bool:
        if not self._on or not deterministic:
            self._since = None
            return False
        if self._since is None:
            self._since = now
        return now - self._since >= DETERMINISTIC_BUDGET_S

    def shown_budget(self, budget_s):
        """The budget the retry notice should state: the short one once it applies."""
        return DETERMINISTIC_BUDGET_S if self._since is not None else budget_s


def _retry_delays(retry, budget_s, hold=None):
    """The retry schedule shared by the sync and async runners: yields how many seconds to wait
    **before** each attempt (0 for the first one).

    Two modes, picked by whether the caller passes a budget:
      - budget_s set   -> keep going until that much wall clock has passed since the first
        attempt. **Both of update's phases use this**: the point is to outlast an upstream that
        is briefly behind, so what matters is elapsed time, not how many attempts fit inside it.
      - budget_s falsy -> `retry` extra attempts, backing off in between. What is left on this
        path is backfill's tail sweep, which deliberately does not retry much on the spot: it
        collects the failures and re-runs the whole set later (see RETRY_ROUNDS in _pipeline),
        because coming back in half a minute beats hammering a wall that has not moved.

    Both modes back off: attempts fired back to back inside one second could only ever survive a
    failure that had already stopped happening.

    `hold` (budget mode only): called once the budget is spent; while it returns True the schedule
    keeps going at the capped backoff instead of ending (see WRITE_QUEUE_FULL_TAG).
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
        elif time.monotonic() >= deadline and not (hold is not None and hold()):
            return
        yield delay
        delay = min(delay * 2, RETRY_BACKOFF_MAX_S)


def _log_retry(height, code, msg, elapsed, delay, budget_s, attempts_left, holding=False):
    """One line per retry, but only once the waits get long enough to matter (RETRY_QUIET_S).

    A 15 minute budget with no output is indistinguishable from a hang, and the failure code has
    to stay visible throughout -- otherwise a genuinely broken function (a typo in a table name)
    looks exactly like a slow upstream for a quarter of an hour. The first couple of retries stay
    quiet on purpose: the common case, an upstream a few seconds behind, recovers inside them and
    should not print anything alarming.

    **How it gives up has to match the mode actually running**: a budget on the time-budget path,
    the attempts left on the attempt-count path. Stating the wrong one makes the wrong thing look
    like the broken thing.
    """
    if delay < RETRY_QUIET_S:
        return
    detail = f": {msg}" if msg else ""
    if holding:
        giving_up = "blockdb's write queue for the target is full; waiting for it to drain"
    elif budget_s:
        mins = int(budget_s // 60)
        giving_up = (f"giving up after {mins} minute{'' if mins == 1 else 's'}" if mins
                     else f"giving up after {int(budget_s)}s")
    else:
        giving_up = f"{attempts_left} attempt{'' if attempts_left == 1 else 's'} left"
    print(f"[update] height {height:,} failed ({code}{detail}); retrying for "
          f"{_fmt_duration(elapsed)} so far, next attempt in {delay}s "
          f"({giving_up})", flush=True)


def _holding(budget_s, elapsed, msg) -> bool:
    """Whether a retry is past its budget and only still going because the write queue is full."""
    return bool(budget_s) and elapsed >= budget_s and is_write_queue_full(msg)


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
    stop = _Deterministic(budget_s)
    queue_full = lambda: is_write_queue_full(last_msg)   # noqa: E731 -- reads the latest failure
    for attempt, delay in enumerate(_retry_delays(retry, budget_s, hold=queue_full)):
        if delay:
            elapsed = time.monotonic() - t0
            _log_retry(height, last_code, last_msg, elapsed, delay,
                       stop.shown_budget(budget_s), retry + 1 - attempt,
                       holding=_holding(budget_s, elapsed, last_msg))
            time.sleep(delay)
        deterministic = False
        try:
            task = _build_task(triple, trigger_sources, make_handler)
            ok, code, msg, written, deterministic = _judge(task.submit(timeout=timeout))
            if ok:
                return (height, True, None, "", written)
            last_code, last_msg = code, msg
        except Exception as e:  # noqa: BLE001 -- any exception counts as a failure, keep retrying
            last_code, last_msg = failure_of(e)
        if stop.give_up(deterministic, time.monotonic()):
            break
    return (height, False, last_code, last_msg, 0)


async def _attempt_async(triple, trigger_sources, make_handler, timeout, gate):
    """One submission of one block -> (ok, code, msg, written); any exception counts as a failure."""
    try:
        task = _build_task(triple, trigger_sources, make_handler)
        return _judge(await task.submit_async(timeout=timeout, gate=gate))
    except asyncio.CancelledError:   # a whole-run abort must not be retried as "this block failed"
        raise
    except Exception as e:  # noqa: BLE001 -- any exception counts as a failure, keep retrying
        code, msg = failure_of(e)
        return (False, code, msg, 0, False)


async def _sleep_unless(delay, replaced):
    """Sleep `delay` seconds, waking early once `replaced()` turns true (see REPLACED)."""
    if replaced is None:
        await asyncio.sleep(delay)
        return
    end = time.monotonic() + delay
    while not replaced():
        left = end - time.monotonic()
        if left <= 0:
            return
        await asyncio.sleep(min(left, REPLACED_POLL_S))


def _log_replaced(triple, failed, code, msg):
    height, block_id = triple.get("height"), triple.get("id")
    if not failed:
        print(f"[update][realtime] height {height:,}: block {block_id} was replaced by a newer "
              f"block at the same height before it ran; skipping it", flush=True)
        return
    detail = f": {msg}" if msg else ""
    print(f"[update][realtime] height {height:,}: block {block_id} was replaced by a newer block "
          f"at the same height; stopped retrying it after {failed} failed "
          f"attempt{'' if failed == 1 else 's'} (last: {code}{detail})", flush=True)


async def _run_one_block_async(triple, trigger_sources, make_handler, retry, timeout, gate,
                               budget_s=None, pacer=None, replaced=None):
    """Async flavour of _run_one_block (used by batched submission, one coroutine per block).

    `pacer` (a BlockPacer): each **attempt** holds one of its in-flight places and reports its
    wall time and outcome back, so the limit follows the measured latency and backs off on a full
    write queue. The backoff sleep between attempts happens outside the place -- a block waiting
    to retry must not keep another block from running.

    `replaced` (realtime only): a callable, true once the subscription has announced this height
    again with another block. No further attempt is made from then on and the result's code is
    REPLACED (see there); an attempt already running is not cut short.
    """
    height = triple.get("height")
    last_code, last_msg = "UNKNOWN", ""
    t0 = time.monotonic()
    stop = _Deterministic(budget_s)
    queue_full = lambda: is_write_queue_full(last_msg)   # noqa: E731 -- reads the latest failure
    gone = lambda: replaced is not None and replaced()   # noqa: E731
    failed = 0
    for attempt, delay in enumerate(_retry_delays(retry, budget_s, hold=queue_full)):
        if delay and not gone():
            elapsed = time.monotonic() - t0
            _log_retry(height, last_code, last_msg, elapsed, delay,
                       stop.shown_budget(budget_s), retry + 1 - attempt,
                       holding=_holding(budget_s, elapsed, last_msg))
            await _sleep_unless(delay, replaced)
        if gone():
            break   # without another attempt
        if pacer is None:
            ok, code, msg, written, deterministic = await _attempt_async(
                triple, trigger_sources, make_handler, timeout, gate)
        else:
            async with pacer.slot():
                # waiting for a place can take a while (hole repair shares the pacer): check again
                if gone():
                    break
                started = time.monotonic()
                ok, code, msg, written, deterministic = await _attempt_async(
                    triple, trigger_sources, make_handler, timeout, gate)
            pacer.record(time.monotonic() - started, ok, msg)
        if ok:
            return (height, True, None, "", written)
        failed += 1
        last_code, last_msg = code, msg
        if stop.give_up(deterministic, time.monotonic()):
            break
    # also when the budget ran out: a replacement that came in during the last attempt still wins
    if gone():
        _log_replaced(triple, failed, last_code, last_msg)
        return (height, False, REPLACED, last_msg, 0)
    return (height, False, last_code, last_msg, 0)


def run_blocks(triples, trigger_sources, make_handler, *,
               concurrency=DEFAULT_BLOCK_CONCURRENCY, retry=DEFAULT_BLOCK_RETRY,
               timeout=None, fail_fast=True, abort_if_first_fails=False, budget_s=None,
               pacer=None):
    """Submit a small batch of block tasks concurrently.

    Args:
        triples:         list[{id, height, timestamp}], one task per block (should be a bounded
                         small batch, see the module docstring).
        trigger_sources: the triggerSources shared by the batch (produced by
                         Pipeline._trigger_sources()).
        make_handler:    make_handler(triple) -> ResultHandler; different handlers for an L2 or
                         L1 target, where the L2 handler needs that block's `block` (writes are
                         anchored to the height).
        concurrency:     in-flight limit (default 1 = serial). Ignored when `pacer` is given.
        pacer:           a BlockPacer deciding the in-flight limit as the batch runs (update's
                         catch-up passes one; backfill's tail does not and stays serial).
        retry:           retries per block (default 3), used when budget_s is not given.
        budget_s:        retry each block for this much wall clock instead of counting attempts
                         (see `_retry_delays`). update's catch-up passes it: after a restart its
                         range sits right behind the chain head, where a briefly-behind upstream
                         is exactly as likely as it is in the realtime phase. Backfill's tail
                         sweep leaves it None on purpose -- it retries by re-running the whole
                         set later, not on the spot.
        fail_fast:       True (update) = as soon as one block still fails after retries, cancel
                         the rest and raise BlockBackfillError; False (backfill tail) = keep
                         going, collect the failures, return once everything ran.
                         With budget_s set, only the **first** failing block burns the budget:
                         fail_fast stops the batch right there, so the cost is one budget per
                         run, not one per block.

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
        return await _run_one_block_async(t, trigger_sources, make_handler, r, timeout, gate,
                                          budget_s, pacer)

    # concurrency=1 by default -> one block at a time (the block cluster is meant to be taken
    # slowly, see the module docstring). With a pacer, map_submit only caps how many coroutines
    # exist (at the pacer's ceiling) and the pacer decides how many of them actually run.
    # closing() makes sure a fail_fast raise cancels whatever has not finished yet (see
    # _async_engine.map_submit)
    window = pacer.max_concurrency if pacer is not None else concurrency
    runs = map_submit(triples, _one, concurrency=window, label="block")
    with closing(runs):
        for height, ok, code, msg, written in runs:
            first_failed = (not ok and abort_if_first_fails and done == 0 and not failures
                            and len(triples) > 1)
            if first_failed and code not in CALLS_ALREADY_RAN:
                # Failing on the very first block usually means a config problem, and the next
                # hundreds of blocks would hit the same wall (retrying each time). map_submit
                # runs the first item to completion on its own, so nothing else is submitted yet.
                raise BlockBackfillError(height, code, msg)
            if first_failed:
                # The function ran and raised on this block's data, which the next block does not
                # share: the same rule as the bundle stage (see CALLS_ALREADY_RAN), so a range
                # that runs block by block reports its failures instead of stopping at the first.
                print(f"[backfill] the first block ({height:,}) failed with {code} -- the "
                      f"function ran and raised on its data, which is not the config problem the "
                      f"trial-run check looks for, so the run continues. Every failure is "
                      f"collected and reported at the end.", flush=True)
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
