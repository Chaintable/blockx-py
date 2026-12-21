"""backfill_block_bundles — submit blockX tasks in bulk over a range of bundles.

P0 scope: the trigger table is a block table and the target table is a block table.

Strategy (see the SDK design notes under docs/block_bundle/):
  1. instantiate a BundleCallConfig per bundle via template.for_bundle(n) (the write handler
     carries no bundle of its own -- the worker reads it off the call config);
  2. submit one coroutine per bundle concurrently (see blockx/_async_engine.py), retrying a
     failed bundle twice by default; how much concurrency there is depends on whether the
     backend still hands out slots, capped at _async_engine.MAX_IN_FLIGHT;
  3. return a BackfillSummary reporting the failures once everything is done.

The config only reports tableId + bundle number and the backend locates the data files itself
(see blockx/_call_config.py), so this layer performs **no IO at all**: no Glue resolution before
submitting and no spark pre-filtering; an operator, if given, is forwarded verbatim in the
config and applied by the backend's duckdb-go.
"""

import asyncio
import time
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from typing import List, Optional

from blockx._async_engine import map_submit
from blockx._bundle import bundle_height_range
from blockx._errors import failure_of
from blockx._failure_codes import (is_comparison_row_failure, meaning, meaning_lines, one_line,
                                   with_meaning)
from blockx._handler import DIRECT
from blockx._task import BLOCK_ONLY_HANDLERS, TaskBuilder, _write_mode, handler_proto_type

DEFAULT_RETRY = 2

# Failure codes that mean the task's **calls already ran**: the builder stage succeeded, so the
# function was found, loaded and its arguments parsed, and what failed is user code raising on
# some of the rows.
#
# The trial-run check (`abort_if_first_fails`) must not fire on these. It exists to catch a config
# problem -- missing function, unwritable target, wrong arguments -- which shows up **before** the
# calls, and which every remaining bundle would hit identically. Rows are the opposite: which ones
# blow up depends on the data, every bundle carries different data, so the first bundle is not a
# representative sample. Aborting on it throws away a run that would have filled every other
# bundle and reported the bad ranges, and it does so **inconsistently**: the check only applies to
# a range of more than one bundle, so the same failing data ran to completion yesterday on a
# 1-bundle range and aborted today on a 5-bundle one, purely because the backlog had grown.
#
# A failing backfill should tell the user what failed, not exit with a traceback.
CALLS_ALREADY_RAN = frozenset({"CALL_FAILED"})


def _fmt_duration(seconds: float) -> str:
    """Seconds -> a compact duration like 1d2h3m4s."""
    seconds = int(seconds)
    d, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f"{d}d")
    if h or d:
        parts.append(f"{h}h")
    if m or h or d:
        parts.append(f"{m}m")
    parts.append(f"{s}s")
    return "".join(parts)


class _DefaultProgress:
    """Default progress callback: prints a line roughly every 1% (at least once per bundle) with
    elapsed / rate / ETA / estimated finish time.

    A fresh instance is created per backfill_block_bundles call (recording the start time); the
    total the callback receives is this run's bundle count, and the remaining time and finish
    time are extrapolated from the average rate so far. It prints newlines rather than \\r
    (notebooks vary in how they handle \\r overwriting, line by line is safer), so at most ~100
    lines.
    """

    def __init__(self):
        self._start = time.monotonic()

    def __call__(self, done: int, total: int, bundle_id: int, ok: bool) -> None:
        step = max(1, total // 100)
        if not (done == total or done % step == 0):
            return
        elapsed = time.monotonic() - self._start
        line = f"[backfill] {done}/{total} bundle"
        if done > 0 and elapsed > 0 and total > 0:
            rate = done / elapsed
            eta = (total - done) / rate
            finish = datetime.now() + timedelta(seconds=eta)
            line += (
                f" | {done / total * 100:.1f}%"
                f" | elapsed {_fmt_duration(elapsed)}"
                f" | ETA {_fmt_duration(eta)}"
                f" | finish ~{finish:%Y-%m-%d %H:%M:%S}"
                f" | ~{rate:.1f} bundle/s"
            )
        print(line, flush=True)


@dataclass
class BackfillFailure:
    """Failure details for a single bundle."""

    bundle_id: int
    code: str
    message: str = ""

    def __str__(self) -> str:
        msg = f": {self.message}" if self.message else ""
        return f"bundle {self.bundle_id}: {self.code}{msg}"


@dataclass
class BackfillSummary:
    """Aggregate result of backfill_block_bundles."""

    total: int = 0
    succeeded: int = 0
    failed: int = 0
    failed_bundles: List[int] = field(default_factory=list)
    failure_codes: Counter = field(default_factory=Counter)
    failure_details: List[BackfillFailure] = field(default_factory=list)
    wall_seconds: float = 0.0
    written_rows: int = 0        # total rows actually persisted (sum of each bundle's handler_result.written_rows)
    # bundles a comparing write mode (if_changed / verify_only) found different from the table
    mismatched_bundles: List[int] = field(default_factory=list)
    # Successful previews from older workers may have no comparison result.
    uncompared_bundles: List[int] = field(default_factory=list)
    debug: bool = False

    @property
    def ok(self) -> bool:
        return self.failed == 0

    def merge_retry(self, retry_summary) -> int:
        """Merge back the result of "retry this summary's failure set" and return how many bundles
        this round recovered.

        The contract is that retry_summary covers **exactly** the whole of self.failed_bundles, so
        the remaining failures are taken straight from retry_summary (including the newest failure
        reasons). total stays put -- it is this run's size and does not change with retries.
        Successes, rows, elapsed time and comparison results accumulate.
        """
        recovered = retry_summary.succeeded
        self.succeeded += recovered
        self.written_rows += retry_summary.written_rows
        self.mismatched_bundles = sorted(set(self.mismatched_bundles)
                                         | set(retry_summary.mismatched_bundles))
        self.uncompared_bundles = sorted(set(self.uncompared_bundles)
                                         | set(retry_summary.uncompared_bundles))
        self.wall_seconds += retry_summary.wall_seconds
        self.failed = retry_summary.failed
        self.failed_bundles = sorted(retry_summary.failed_bundles)
        self.failure_codes = Counter(retry_summary.failure_codes)
        self.failure_details = sorted(retry_summary.failure_details,
                                      key=lambda d: d.bundle_id)
        return recovered

    def __str__(self) -> str:
        rate = (100.0 * self.failed / self.total) if self.total else 0.0
        lines = [
            "=" * 56,
            f"[backfill] bundles={self.total}  wall={_fmt_duration(self.wall_seconds)}"
            + (f"  (~{self.total / self.wall_seconds:.1f} bundle/s)"
               if self.wall_seconds > 0 else ""),
            f"  submitted / submit failed = {self.succeeded} / {self.failed}  (failure rate {rate:.1f}%)",
        ]
        lines.append("  debug, nothing written" if self.debug else
                     f"  rows written as reported by worker = {self.written_rows}")
        if self.uncompared_bundles:
            lines.append(f"  bundles without a comparison result = {self.uncompared_bundles}")
        if self.mismatched_bundles:
            lines.append(f"  bundles that differ from the table = {self.mismatched_bundles}")
        if self.failed:
            lines.append(f"  failure codes  = {dict(self.failure_codes)}")
            lines.extend(meaning_lines(self.failure_codes))
            lines.append(f"  failed bundles = {self.failed_bundles}")
            if self.failure_details:
                lines.append("  failure details:")
                for detail in self.failure_details:
                    lines.append(f"    - {detail}")
        if not self.debug:
            lines.append("  ⚠ \"submitted\" means the worker accepted the work, not that the data "
                         "is in the table: writing happens asynchronously in the background.")
            lines.append("    For real progress, open the target table's _write table in the frontend.")
        lines.append("=" * 56)
        return "\n".join(lines)


def _written_rows(result) -> int:
    """Take the number of rows actually persisted from a task result's handler_result (the write
    handler's payload); 0 when unavailable."""
    hr = getattr(result, "handler_result", None)
    if isinstance(hr, dict):
        try:
            return int(hr.get("written_rows", 0) or 0)
        except (TypeError, ValueError):
            return 0
    return 0


def _is_matched(result):
    """The handler result's `is_matched` (a comparing write mode); None when there is none."""
    hr = getattr(result, "handler_result", None)
    if isinstance(hr, dict) and isinstance(hr.get("is_matched"), bool):
        return hr["is_matched"]
    return None


async def _run_one(bundle_id, config, handler, retry, timeout, gate):
    """Submit a single bundle, retrying at most `retry` times. Returns
    (bundle_id, ok, code, msg, written, matched) -- matched is the handler result's `is_matched`
    (None when the handler did not compare).

    config.for_bundle(n) only fills a bundle id into the template (pure memory, no IO), so the
    whole coroutine makes exactly one network round trip: submitting the task. Every attempt
    rebuilds the Task (fresh task_id) so retries never reuse an id.
    """
    last_code = "UNKNOWN"
    last_message = ""
    call_config = config.for_bundle(bundle_id)
    for _ in range(retry + 1):
        try:
            task = TaskBuilder.build(call_config=call_config, handler=handler)
            # The cluster is derived automatically by Task.submit_async from the config type
            # (BundleCallConfig -> bundle cluster); cluster is not passed explicitly, see
            # _route_cluster in blockx/_task.py.
            result = await task.submit_async(timeout=timeout, gate=gate)
            if bool(result.task_result.success):
                return (bundle_id, True, None, "", _written_rows(result), _is_matched(result))
            last_code = getattr(result.task_result, "failure_code", "") or "UNKNOWN"
            last_message = one_line(
                getattr(result.task_result, "failure_message", "")
                or getattr(result.task_result, "message", ""))
        except asyncio.CancelledError:   # a whole-run abort must not be retried as "this bundle failed"
            raise
        except Exception as e:  # noqa: BLE001 -- any submit exception becomes a failure code, keep retrying
            last_code, last_message = failure_of(e)
    return (bundle_id, False, last_code, last_message, 0, None)


def _check_handler(handler):
    """Backfill always runs on the bundle cluster, so the handler must be one that works there;
    anything else raises right here.

    Otherwise the task would have to finish every call of a bundle before the writer stage
    reports plugin not found / missing blockBundle, burning hundreds or thousands of bundles.
    Two things are caught:
      - ReturnValue: the bundle cluster does not register this plugin at all, and backfill should
        not use it anyway (results go back to the client instead of into a table).
      - a BlockTableWriteHandler already bound to a single block: the config it emits carries
        block and not blockBundle, which the bundle cluster's write implementation rejects.
    """
    handler_type = handler_proto_type(handler)
    if handler_type in BLOCK_ONLY_HANDLERS:
        raise ValueError(
            f"backfill runs on the bundle cluster, which does not support {handler_type} "
            "(that cluster's worker does not register this plugin). Pass a write handler "
            "(BlockTableWriteHandler / NormalTableWriteHandler / TimeTableWriteHandler) instead; "
            "if you only want the results back in the client, do not use backfill at all -- "
            "submit a single task with TaskBuilder.build(...).submit()."
        )


def _check_concurrency(concurrency):
    """None -> no caller ceiling (real concurrency comes from backend slot backpressure, capped at
    _async_engine.MAX_IN_FLIGHT); <1 raises.
    Returns the normalised value."""
    if concurrency is None:
        return None
    concurrency = int(concurrency)
    if concurrency < 1:
        raise ValueError(f"concurrency must be >= 1, got {concurrency}")
    return concurrency


def run_bundle_ids(
    bundle_ids,
    config,
    handler,
    *,
    concurrency: Optional[int] = None,
    retry: int = DEFAULT_RETRY,
    timeout: Optional[float] = None,
    progress=None,
    abort_if_first_fails: bool = False,
    retry_later: bool = False,
) -> BackfillSummary:
    """Submit one task for each bundle id in **a given set** -- they need not be contiguous.

    `backfill_block_bundles` is the "contiguous range" flavour of this (it validates the range and
    calls in here); retrying the scattered failures after a full run also goes through here. The
    arguments mean the same as in `backfill_block_bundles`, plus:
        retry_later: only affects the wording -- True means the caller will retry everything at
                     the end, so the failure line says so explicitly and users do not read a x
                     as final.
    """
    bundle_ids = list(bundle_ids)
    _check_handler(handler)
    concurrency = _check_concurrency(concurrency)
    on_progress = _DefaultProgress() if progress is None else progress

    comparing = _write_mode(handler) != DIRECT
    summary = BackfillSummary(total=len(bundle_ids), debug=bool(getattr(handler, "debug", False)))
    t0 = time.monotonic()

    first = bundle_ids[0] if bundle_ids else None

    async def _one(n, gate):
        # The first unit is a "trial run": if it fails with a config-problem code the whole run
        # aborts (abort_if_first_fails), so a single transient blip must not be mistaken for a
        # config error -- even when the caller passed retry=0 (deferring failures to a final retry
        # round) it still retries on the spot. map_submit runs the first item alone, and n == first
        # is that item.
        r = max(retry, DEFAULT_RETRY) if (abort_if_first_fails and n == first) else retry
        return await _run_one(n, config, handler, r, timeout, gate)

    # Run concurrently: one coroutine per bundle, no threads; how many run at once depends on
    # whether the backend still hands out slots, capped at MAX_IN_FLIGHT
    runs = map_submit(bundle_ids, _one, concurrency=concurrency, label="backfill")
    explained = set()
    with closing(runs):
        done = 0
        for bundle_id, ok, code, message, written, matched in runs:
            data_failure = code in CALLS_ALREADY_RAN or is_comparison_row_failure(code, message)
            if (not ok and done == 0 and abort_if_first_fails and len(bundle_ids) > 1
                    and not data_failure):
                # Failing on the very first one usually means a config problem (missing function /
                # unwritable target / wrong arguments), and the next hundreds would hit the same
                # wall. map_submit runs the first item alone before spreading the rest, so nothing
                # else has been submitted yet and stopping here costs the least.
                raise RuntimeError(
                    f"the first bundle ({bundle_id}) failed: {with_meaning(code, message)}"
                    + (f" -- {message}" if message else "")
                    + f". This usually means a config problem (missing function / unwritable "
                      f"target table / wrong arguments); the remaining {len(bundle_ids) - 1} were "
                      f"not submitted. Fix it and rerun -- "
                      f"backfill_block_bundles(..., abort_if_first_fails=False) skips this check "
                      f"(Pipeline.backfill always runs it)."
                )
            if not ok and done == 0 and abort_if_first_fails and data_failure:
                # Said once, where the abort would have been: otherwise a reader who knows about
                # the trial run wonders why it did not fire.
                print(
                    f"[backfill] the first bundle failed with {code} -- it failed on some of its "
                    f"rows, which is not the config problem the trial-run check looks for, so "
                    f"the run continues. Every failure is collected and reported in the summary "
                    f"at the end.",
                    flush=True,
                )
            if ok:
                summary.succeeded += 1
                if not summary.debug:
                    summary.written_rows += written
                if matched is False:
                    summary.mismatched_bundles.append(bundle_id)
                elif comparing and matched is None:
                    summary.uncompared_bundles.append(bundle_id)
            else:
                summary.failed += 1
                summary.failed_bundles.append(bundle_id)
                summary.failure_codes[code] += 1
                summary.failure_details.append(BackfillFailure(bundle_id, code, message))
                # Print failures as they happen instead of making the user wait for the whole
                # batch. Results come back through a queue to the calling thread and are printed
                # at a single point, so they never interleave. The final summary still reports
                # everything (distribution + list).
                lo, hi = bundle_height_range(bundle_id)   # report heights so users can rerun directly
                print(
                    f"[backfill] ✗ heights [{lo:,}, {hi:,}] failed: {code}"
                    + (f" -- {message}" if message else "")
                    + (" (noted; will be retried after the whole run)" if retry_later else ""),
                    flush=True,
                )
                explanation = meaning(code, message)
                if explanation and explanation not in explained:
                    # once per explanation: a run can fail thousands of bundles
                    explained.add(explanation)
                    print(f"[backfill]   {code}: {explanation}", flush=True)
            done += 1
            if on_progress is not None:
                try:
                    on_progress(done, summary.total, bundle_id, ok)
                except Exception:  # noqa: BLE001 -- a failing progress callback must not break the backfill
                    pass

    summary.wall_seconds = time.monotonic() - t0
    summary.failed_bundles.sort()
    summary.mismatched_bundles.sort()
    summary.uncompared_bundles.sort()
    summary.failure_details.sort(key=lambda d: d.bundle_id)
    return summary


def backfill_block_bundles(
    start_bundle_id: int,
    end_bundle_id: int,
    config,
    handler,
    *,
    concurrency: Optional[int] = None,  # DEPRECATED: see the docstring
    retry: int = DEFAULT_RETRY,
    timeout: Optional[float] = None,
    progress=None,
    abort_if_first_fails: bool = True,
    retry_later: bool = False,
) -> BackfillSummary:
    """Submit one blockX task per bundle in [start_bundle_id, end_bundle_id] (inclusive).

    Args:
        start_bundle_id / end_bundle_id: the bundle range, inclusive on both ends.
        config:  a BundleCallConfigTemplate (no bundle id), instantiated per bundle with
                 for_bundle(n).
        handler: for block-table writes pass a BlockTableWriteHandler template (without
                  bundle identity of its own -- the worker takes it from the call config); for
                  normal-table writes pass a NormalTableWriteHandler.
        concurrency: [DEPRECATED, to be removed] in-flight task ceiling. **Default None = no
                  caller ceiling** (the SDK still caps in-flight tasks at 500, override with
                  BLOCKX_MAX_IN_FLIGHT; an explicit value above it is clamped too): one coroutine
                  per bundle (no threads), and failing to reserve a slot
                  (full / RESOURCE_EXHAUSTED) backs off **indefinitely** instead of failing -- so
                  real concurrency automatically equals "the number of slots the backend can hand
                  out right now" and follows backend scaling; users neither need to nor should set
                  it.
                  An explicit value still works (as a soft in-flight cap) but can only hold you below
                  what the backend would give.
        retry:   **on-the-spot** retries per bundle (default 2, i.e. at most 3 attempts).
                  `pipe.backfill` passes 0 -- it does not retry midway but sweeps the failures in
                  two rounds after the whole run (see Pipeline.backfill).
        retry_later: only affects the wording, see run_bundle_ids.
        abort_if_first_fails: abort the whole run when the first bundle still fails after retries
                  (default True). A failure on the very first one is almost always a config
                  problem (missing function / unwritable target / wrong arguments), and letting
                  hundreds more hit the same wall (retrying each time) is pure waste. Pass False
                  to restore "collect failures and keep going".
                  **Codes in CALLS_ALREADY_RAN never abort**, whatever this is set to: the calls
                  having run rules out the config problem this is looking for, and which rows
                  raise is data the next bundle does not share.
        timeout: how long a single task may run on the worker (seconds) ->
                  TaskInput.task_timeout_ms, enforced by the worker (killed at the deadline,
                  returning TIMED_OUT); None uses the worker default. Note this is not how long
                  the client waits. The ceiling is the worker's maxTaskTimeoutMs (8h in the
                  current deployment); above that the worker rejects it with InvalidArgument.
        progress: progress callback. Large ranges (hundreds or thousands of bundles) take a long
                  time, so progress is printed by default rather than leaving the user waiting:
                  - None (default): print progress to stdout -- one line per ~1% completed, with
                    elapsed / rate / ETA / estimated finish time (_DefaultProgress).
                  - a callable: progress(done, total, bundle_id, ok) is called as each bundle
                    finishes and decides how to display it (the default progress line is then
                    not printed).
                  - for silence: pass progress=lambda *a: None.

    Returns:
        BackfillSummary: success/failure counts, the failed bundle list, the failure-code
        distribution and the wall-clock duration.
    """
    if end_bundle_id < start_bundle_id:
        raise ValueError(
            f"end_bundle_id({end_bundle_id}) < start_bundle_id({start_bundle_id})"
        )
    _check_handler(handler)
    concurrency = _check_concurrency(concurrency)
    return run_bundle_ids(
        range(start_bundle_id, end_bundle_id + 1), config, handler,
        concurrency=concurrency, retry=retry, timeout=timeout, progress=progress,
        abort_if_first_fails=abort_if_first_fails, retry_later=retry_later,
    )
