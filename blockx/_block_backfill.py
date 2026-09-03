"""Block-granularity concurrent backfill runner -- used by Pipeline.update's catch-up phase
(see docs/pipeline-plan.md §3).

Parallel to _backfill.py (bundle granularity, reading the trigger table's S3 copy), except
that here:
  - one `BlockTableCallConfig` task is submitted per height, and the worker reads the source
    data **online** from blockdb at that height (slow, but independent of the S3 copy; used to
    "finish the tail" or to run from 0 when nobody has backfilled);
  - concurrency defaults to 1 = **serial** (hard-coded; it went 10 -> 4 -> 1 over time because
    the per-block path misbehaves at higher concurrency), and a failed block is retried `retry`
    times; batch submission shares the coroutine engine (_async_engine) with the bundle
    backfill, but with concurrency 1 it effectively runs one block after another;
  - **fail-fast**: if a block still fails after retries, stop and raise `BlockBackfillError`
    (update does not skip -- it reports and stops).

The caller (update) feeds blocks in batches of BATCH (300 by default), so a single run_blocks
call handles one bounded batch; this runner no longer shards on its own.
"""

import asyncio
from contextlib import closing

from blockx._async_engine import map_submit
from blockx._backfill import _abort_if_throttled, _written_rows
from blockx._call_config import BlockTableCallConfig
from blockx._task import TaskBuilder

DEFAULT_BLOCK_CONCURRENCY = 1
DEFAULT_BLOCK_RETRY = 3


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


# The sync version serves the realtime per-block path (run_one_block), the async one serves
# batched run_blocks. They differ only by await: the realtime path is update's main line and
# runs a single block at a time, so there is no concurrency to gain by moving it onto the
# event loop.
def _run_one_block(triple, trigger_sources, make_handler, retry, timeout):
    """Submit the block task for a single height, retrying at most `retry` times. Returns
    (height, ok, code, msg, written)."""
    height = triple.get("height")
    last_code, last_msg = "UNKNOWN", ""
    for _ in range(retry + 1):
        try:
            task = _build_task(triple, trigger_sources, make_handler)
            ok, code, msg, written = _judge(task.submit(timeout=timeout))
            if ok:
                return (height, True, None, "", written)
            last_code, last_msg = code, msg
        except Exception as e:  # noqa: BLE001 -- any exception counts as a failure, keep retrying
            _abort_if_throttled(e, f"block {height}")
            last_code = f"EXC:{type(e).__name__}"
            last_msg = str(e)
    return (height, False, last_code, last_msg, 0)


async def _run_one_block_async(triple, trigger_sources, make_handler, retry, timeout, gate):
    """Async flavour of _run_one_block (used by batched submission, one coroutine per block)."""
    height = triple.get("height")
    last_code, last_msg = "UNKNOWN", ""
    for _ in range(retry + 1):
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
            _abort_if_throttled(e, f"block {height}")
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
                  retry=DEFAULT_BLOCK_RETRY, timeout=None):
    """Submit the block task for a single height (realtime per-block path); if it still fails
    after retries, raise BlockBackfillError.

    Single-block version with the same semantics as run_blocks: update does not skip, it stops
    on failure. Returns that block's height.
    """
    height, ok, code, msg, _written = _run_one_block(
        triple, trigger_sources, make_handler, retry, timeout)
    if not ok:
        raise BlockBackfillError(height, code, msg)
    return height
