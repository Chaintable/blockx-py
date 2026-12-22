"""Pipeline — the high-level wrapper (see docs/pipeline-plan.md).

Users see only two verbs, with bundles / clusters / slots / watch hidden away:
  - backfill(start, end=None): bulk historical backfill (fast bundles + exact
                                           blocks at the two ends).
  - update(...):                           realtime plus its own block backfill (catch up first,
                                           then switch to a subscription once level).

blockdb-py is imported lazily: at runtime the Pipeline reads `_height`, opens subscriptions and
queries meta, all of which need blockdb-py, but `import blockx` must not hard-depend on it.
"""

import collections
import concurrent.futures
import heapq
import math
import os
import queue
import sys
import threading
import time
import traceback
from dataclasses import dataclass
from typing import Optional

from blockx._async_engine import SlotGate, _LoopThread
from blockx._backfill import backfill_block_bundles, run_bundle_ids, _fmt_duration
from blockx._block_backfill import (
    DEFAULT_BLOCK_RETRY,
    REPLACED,
    RETRY_BUDGET_S,
    BlockBackfillError,
    _run_one_block_async,
    run_blocks,
)
from blockx._block_pacer import BlockPacer, block_interval_from_triples, _to_epoch_s
from blockx._bundle import BUNDLE_SIZE, bundle_height_range
from blockx._call_config import BundleCallConfigTemplate
from blockx._failure_codes import meaning_lines
from blockx._handler import (
    DIRECT,
    IF_CHANGED,
    VERIFY_ONLY,
    BlockTableWriteHandler,
    NormalTableWriteHandler,
    TimeTableWriteHandler,
    _normalize_mode,
)

# -- update orchestration constants (see docs/pipeline-plan.md §1/§3; tunable after proxy measurements) --
BATCH = 300                       # heights per catch-up batch (= scan batch = submission granularity)
# backfill: a whole bundle ending within this many blocks of where upstream is ready runs block by
# block instead. BlockDB leaves a table's newest heights unmerged (single-height `_height` rows,
# open to a reorg), so their bundle is not settled yet.
BUNDLE_HEAD_MARGIN = 10
# backfill: likewise for a whole bundle whose last block is younger than this. A bundle task reads
# the bundle's lake file, which BlockDB exports only some minutes after the bundle fills; until
# then the task fails with "bundle file not found". Measured on 14 chains (287 bundles): the file
# shows up 4.4 minutes after the bundle's last block at the median, 8.3 at p90, 10.2 at most.
BUNDLE_HEAD_EXPORT_S = 15 * 60
RESCAN_S = 60                     # how often to rescan the target `_height` while backfilling blocks (to see how far others got)
# Look-back is a **number of blocks** now, not seconds: that is what Subscribe takes, and it is
# resolved per table against that table's own chain, so one number means the same thing whatever
# the block time is.
DEFAULT_LOOKBACK = 100               # update()'s default, and the overlap window at the realtime seam
# Subscribe replays at most this far back (BlockDB's subscribe.max_lookback) and refuses a lookback
# whose first block is older with INVALID_ARGUMENT. On a slow chain DEFAULT_LOOKBACK blocks can
# span more than that (metis: about 36s a block, so 100 blocks is about an hour), so once the
# server has refused one, the next subscription replays only the blocks inside it (see
# _fit_lookback). The full lookback is always asked for first: the server alone knows its window.
SUBSCRIBE_MAX_LOOKBACK_S = 60 * 60
SUBSCRIBE_LOOKBACK_SLACK_S = 30     # the cut, once refused, stays this far inside that limit: for the moment between this read and the server's, and any clock difference
PROGRESS_INTERVAL_S = 5              # update progress print interval (seconds): too dense floods, too sparse looks dead
IDLE_CHECK_S = 3 * 60                # realtime phase: self-check after this long without a block (who are we waiting on / did we miss one)
REALTIME_POLL_S = 1                  # realtime phase: how often the main thread looks at finished block tasks while no block arrives
REALTIME_BACKLOG_MAX = 1000          # realtime: events kept in memory; beyond this only the bare height is kept (see _Deferred)
REALTIME_DEFER_SPAN = 300            # realtime: deferred heights resolved per chain.block read span at most this many heights
INTERVAL_SAMPLE_BLOCKS = 200         # how many recent chain.block heights the block-interval probe spans (see BlockPacer)
BACKFILL_HINT_S = 30 * 60            # fill blocks: expected to take longer than this to catch up -> suggest a bundle backfill (and keep filling)
BACKFILL_HINT_AFTER_S = 30           # ... judged only after this long, so the speed is measured rather than guessed
CHAIN_BLOCK_WAIT_S = 60              # fill blocks: how long to wait for chain.block to show a height upstream already has
CHAIN_BLOCK_POLL_S = 2               # ... polling this often
# Realtime phase: slow hole repair on the side (see _HoleRepair, docs/pipeline-plan.md §9)
REPAIR_SCAN_S = 60                   # how often the target's `_height` is rescanned for holes
REPAIR_FALLBACK_GAP_S = 60           # pause after an unexpected error in the repair thread
REPAIR_FETCH = 300                   # chain.block triples fetched per read
REPAIR_SETTLE_S = 60                 # heights younger than this are not holes yet: `_height` registers ~20s after the write
REPAIR_SETTLE_FALLBACK_BLOCKS = 100  # ... the same margin in blocks while the block interval is unknown
REPAIR_MAX_S = 30 * 60               # a hole taking longer than this at the repair speed also gets a pipe.backfill notice
REPAIR_SLOW_AFTER_SCANS = 3          # a height that failed this many scans in a row is reported and retried less often...
REPAIR_SLOW_RETRY_S = 5 * 60         # ... once every this many seconds, forever: repair never gives a height up
REPAIR_RENOTICE_SCANS = 3            # the big-hole notice repeats after this many scans without the holes shrinking
# Realtime phase: a source far behind the others (see _BacklogWatch)
BACKLOG_CHECK_S = 5                  # how often realtime looks at what the subscription holds back / dropped
BACKLOG_WARN_S = 10 * 60             # the "a source is far behind" warning repeats this often while it lasts
SKIPPED_NOTICE_S = 60                # at most one "heights a source skipped" line per this many seconds
UPSTREAM_DIVERGE_S = 60 * 60         # startup: upstreams further apart than this many seconds of blocks get a warning
REALTIME_RESTART_WAIT_S = 10         # how long to wait before resubscribing after the realtime phase died (avoid spinning)
PUMP_JOIN_S = 10                     # ceiling on waiting for the block-reader thread to wind down when leaving realtime
_STREAM_END = object()               # sentinel in the queue: the block-reader thread finished
MAX_FAIL_LINES = 20                  # at most this many individual failure lines in the summary (beyond that just a count, to avoid flooding)
# Backfill retry strategy: **no retries midway**; once the whole run is done, the failures are
# swept RETRY_ROUNDS more times. Retrying on the spot usually hits the same wall (slots full /
# backend scaling / upstream blip), whereas coming back later succeeds far more often -- and it
# does not slow the main run down. The total number of attempts is still 3, the same as the old
# "retry twice on the spot", only the timing moved.
RETRY_ROUNDS = 2                     # automatic retry rounds at the end
RETRY_WAIT_S = 30                    # pause before each retry round (time for transient faults to clear)
# Backoff retries for read-only RPCs (reading `_height` / querying meta / scanning triples), see `_retry_read`.
READ_RETRY = 3                       # attempts beyond the first
READ_RETRY_BASE_S = 1                # backoff base, doubling each time: 1s -> 2s -> 4s (7s extra at worst)
# Being rate-limited is not a blip and gets its own, far more patient policy (see `_retry_read`):
# it is an allowance that refills on a schedule of its own, so the only question is how long to
# wait. By default, for as long as it takes, like reserve's queueing: the caller here is a
# long-running pipeline, for which waiting out a rate window is always cheaper than dying and
# starting over -- a fixed cap would kill a run that finished all its bundles and only had one
# small scan left -- and the "still waiting" line every minute keeps the wait visible.
READ_THROTTLE_WAIT_S = float(os.environ.get("BLOCKX_READ_THROTTLE_WAIT_S", "0"))  # 0 = wait forever
READ_THROTTLE_BASE_S = 2             # first pause, doubling up to the cap
READ_THROTTLE_MAX_S = 30             # a window measured in minutes is not worth polling per second
READ_THROTTLE_NOTICE_S = 60          # at most one "still waiting" line per this many seconds


def _table_name(t) -> str:
    return getattr(t, "name", t) if t is not None else ""


def _read_throttle_notice(what, err, waited_s, paced) -> str:
    """The "we are waiting, nothing is wrong" line for a rate-limited read (see `_retry_read`).

    Printed to **stdout**, like the reserve path's account-limit notice and for the same reason:
    the notebook front end colours by stream, not by content (stderr renders red as "error"), and a
    line whose whole job is to say the run is healthy must not argue the opposite.
    """
    detail = str(err.details() or "").replace("\n", " ")[:200]
    budget = (f"giving up after {int(READ_THROTTLE_WAIT_S)}s" if READ_THROTTLE_WAIT_S
              else "waiting for as long as it takes")
    if paced:
        cause = (f"the proxy is pacing this instance's requests ({detail}). The call was turned "
                 f"away before it reached blockDB, so nothing was read and nothing was lost, and "
                 f"the allowance refills in milliseconds")
    else:
        cause = (f"the account's read allowance is used up for the moment ({detail}). It is a "
                 f"rate window shared by everything this account is running, not a broken run: it "
                 f"refills on its own and this waits for it instead of failing the pipeline")
    return (f"[pipeline] {what}: {cause}. Waited {int(waited_s)}s so far, {budget}. To finish "
            f"sooner, run fewer things at once rather than restarting.")


def _retry_read(what, call, *, wait_out_throttle=True):
    """Run a **read-only** backend call, retrying with backoff on a blip and only raising once
    the attempts run out.

    catch-up is a long-running loop: each round reads the target's `_height`, reads every
    upstream's consensus height, and scans block triples once per small batch. These calls are
    read-only and idempotent, so retrying has no side effects, whereas a backend blip
    propagating out of `update()` exits the process, and the scheduler then restarts the whole
    pipeline to redo catch-up -- far more expensive than waiting a few seconds in place. The
    blips seen in practice (`UNAVAILABLE: ... i/o timeout`, an `INTERNAL` serialisation error)
    all go away on a later read.

    Only the codes that **might** be transient are retried. `NOT_FOUND` / `INVALID_ARGUMENT` /
    `PERMISSION_DENIED` and friends would answer the same a hundred times over, so they raise
    immediately -- especially `NOT_FOUND`, which `_block_table_meta` uses to tell L1 from L2, so
    waiting here would be pure delay. `INTERNAL` counts as retryable: the backend stuffs every
    internal error into that code (including raw MySQL "table does not exist" text), so at worst
    a genuine error takes 7 more seconds to report the same thing, in exchange for surviving real
    blips.

    **Being rate-limited is not a blip and is waited out on its own, much longer budget.** Two
    rejections mean "you are going too fast", and neither is a fault: the account's rate window
    (`RESOURCE_EXHAUSTED: throttled for read operation on service blockdb_scan`, a sliding window
    shared by everything the account runs, minutes to refill) and the proxy's per-instance limiter
    (`FAILED_PRECONDITION: rate limit exceeded`, refills in milliseconds). Both are decided before
    the read reaches blockDB, so retrying is free, and both come back on their own -- there is
    nothing for the caller to decide except how long to wait. Three attempts inside 7 seconds is
    not a wait for either: catch-up's very first scan hitting the window would take the process
    down, the scheduler would restart it into the same window, and that restart loop is exactly
    what this avoids.

    That patience is deliberately **this layer's** and not blockdb-py's. A user calling
    `NormalTable.scan` directly gets the rejection raised at once, as they should -- it is their
    call and their decision -- whereas `Pipeline` owns its own reads, so waiting is the pipeline's
    business and not something the user should have to see, let alone handle.

    `wait_out_throttle=False` opts out for reads whose value expires: the idle self-check only
    prints a status line, so blocking the realtime loop in it for minutes would cost more than the
    line is worth.
    """
    import grpc  # lazy import: only used to inspect status codes, and like blockdb-py it must not become an `import blockx` dependency
    # The throttle markers live in the reserve path, which matches the same two rejections; one
    # definition for the SDK, so a reworded backend message cannot be handled in one place only.
    from blockx._grpc_client.blockx.task import is_rate_limited, is_usage_throttled

    retryable = {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.UNKNOWN,
    }
    delay = READ_RETRY_BASE_S
    left = READ_RETRY
    throttled_since = None     # when the current run of rate-limit rejections started
    throttle_delay = READ_THROTTLE_BASE_S
    notice_due = 0.0
    while True:
        try:
            return call()
        except grpc.RpcError as e:  # noqa: PERF203
            paced = is_rate_limited(e)
            if wait_out_throttle and (paced or is_usage_throttled(e)):
                # Waiting out a rate window spends no attempts: `left` is the budget for things
                # that look like faults, and this is not one of them.
                now = time.monotonic()
                if throttled_since is None:
                    throttled_since = now
                waited = now - throttled_since
                remaining = (READ_THROTTLE_WAIT_S - waited) if READ_THROTTLE_WAIT_S else None
                if remaining is not None and remaining <= 0:
                    # Outlived the budget: no longer "a window about to refill", so report it
                    # rather than hang. The original error is raised, untouched.
                    raise
                if now >= notice_due:
                    notice_due = now + READ_THROTTLE_NOTICE_S
                    print(_read_throttle_notice(what, e, waited, paced), flush=True)
                time.sleep(throttle_delay if remaining is None else min(throttle_delay, remaining))
                throttle_delay = min(throttle_delay * 2, READ_THROTTLE_MAX_S)
                continue
            if left == 0 or e.code() not in retryable:
                raise
            detail = str(e.details() or "").replace("\n", " ")[:200]
            print(f"[pipeline] {what} failed ({e.code().name}: {detail})"
                  f" -- retrying in {delay}s, {left} attempts left", flush=True)
            left -= 1
            time.sleep(delay)
            delay *= 2


def _bundle_of(height: int) -> int:
    """Block height -> the id of the bundle containing it.

    Bundle semantics (see _bundle.py): bundle 0 = height 0; bundle N = (N-1)*1000+1 .. N*1000.
    """
    if height < 0:
        raise ValueError(f"block height must not be negative: {height}")
    if height == 0:
        return 0
    return (height - 1) // BUNDLE_SIZE + 1


def _source_latest_height(source_names) -> int:
    """The [strict consensus] across several sources = min = the highest height every source has
    processed [contiguously].

    A source's consensus comes from the server (see `_consensus_height`: the right end of the first
    contiguous interval, stopping at the first gap, and only if that interval starts at the start
    block); taking the min across sources guarantees that every source has data at that height and
    that no source's gap is crossed. Used by backfill's default end and by update's latest. No
    sources -> 0.
    """
    if not source_names:
        return 0
    return min(_consensus_height(name) for name in source_names)


def _upstream_heights(names, *, wait_out_throttle=True) -> dict:
    """Per-upstream consensus heights `{table name: height}` (one RPC per table; the caller takes
    the min and reports who is lagging).

    `wait_out_throttle=False` is for the callers that only want to print the numbers (see
    `_retry_read`); the ones deciding a range keep the patient default.
    """
    return {name: _consensus_height(name, wait_out_throttle=wait_out_throttle) for name in names}


def _upstream_positions(sources, requires, seen=None) -> dict:
    """How far each upstream is **as alignment sees it** `{table name: height}`, for telling which
    one lags: a required table by its consensus height (that is what holds a height back), a source
    by the highest block it has -- `seen[name] = (lowest, highest)` from the subscription when it
    delivered something, else the top of its `_height`.

    Not a source's consensus height: an old hole pins that while the table streams live blocks
    (a few blocks written hours late), and alignment matches sources by their
    events, so it would name a table that is not holding anything back.
    """
    out = {}
    for name in sources:
        if name in requires:
            continue                   # a dual-membership table is held to its consensus
        lo_hi = (seen or {}).get(name)
        if lo_hi:
            out[name] = lo_hi[1]
        else:
            covered = _covered_intervals(name, wait_out_throttle=False)
            out[name] = max((hi for _lo, hi in covered), default=0)
    for name in requires:
        out[name] = _consensus_height(name, wait_out_throttle=False)
    return out


def _block_table_meta(table_name, *, wait_out_throttle=True):
    """Check whether a table is an L2 block table; if so return its block_table meta, else None.

    Returns `{id, type, chain_id, start_height}` for an L2 block table (type is one of
    state/event/..., chain_id is its chain, start_height is described in `_start_height`); a plain
    L1 table returns None. It goes through blockdb-py's `BlockMetaService.GetBlockTable`, an
    internal advanced interface (the SDK exposes no public entry point), so it is taken from
    `_grpc_client`; switch over once blockdb-py exposes a public meta accessor.

    L1 detection: GetBlockTable returns NOT_FOUND for a non-block table -> None (confirmed
    against the proxy: the L1 table `address.address_received_nft.eth` returns
    `NOT_FOUND: block table ... not found`, while the L2 `chain.block.op` returns
    `{id, type:'event', chain_id:'op', start_height:0}`). An empty id also falls back to L1.
    """
    import grpc  # for blockdb-py's status code checks
    from blockdb._grpc_client.blockdb import get_block_table  # internal meta entry point

    try:
        meta = _retry_read(f"query the block table meta of {table_name}",
                           lambda: get_block_table(table_name),
                           wait_out_throttle=wait_out_throttle)
    except grpc.RpcError as e:  # noqa: PERF203
        if e.code() == grpc.StatusCode.NOT_FOUND:
            return None  # not a block table -> a plain L1 table
        raise
    bt = (meta or {}).get("block_table") or {}
    return bt if bt.get("id") else None


def _target_kind(table_name) -> str:
    """Which kind of table the pipeline is writing into, i.e. which write handler it needs:

        "block"  -> an L2 block table   -> BlockTableWriteHandler
        "time"   -> a time table        -> TimeTableWriteHandler
        "normal" -> a plain L1 table    -> NormalTableWriteHandler

    A time table is not a block table (`GetBlockTable` answers NOT_FOUND for it, exactly like for
    an L1 table), so the L2 probe alone cannot tell the two apart and every time-table target
    would silently be written as a normal upsert. The generic table meta does distinguish them:
    `type` is `event` / `state` for a block table, `time` for a time table and `table` (or empty
    on older tables) for a plain one.

    Called once per backfill / update run, so the extra GetTable RPC does not repeat.
    """
    import grpc
    from blockdb._grpc_client.blockdb import get_table

    try:
        resp = _retry_read(f"query the table meta of {table_name}",
                           lambda: get_table(table_name))
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.NOT_FOUND:
            resp = None     # _assert_table_exists reports a missing table with a better message
        else:
            raise
    if ((resp or {}).get("table") or {}).get("type") == "time":
        return "time"
    return "block" if _block_table_meta(table_name) is not None else "normal"


_start_height_cache = {}


def _start_height(table_name) -> int:
    """A table's [start height]: **anything below it does not exist by definition**, so it must
    not be backfilled and cannot be written either.

    All three server-side write paths enforce it (per-block writes / bundle writes / batch writes
    all answer QueryRejected below the start; a bundle is only rejected when it lies entirely
    below the start, one straddling it is allowed), and consensus heights count from it too. So
    every "where do we start" question in this pipeline has to ask it rather than defaulting to 0
    -- most tables really are 0, but not all (and the value can change, see below).

    A plain L1 table, or one that cannot be found -> 0 (there is no such thing as a block height).

    **Cached in-process**: every catch-up round would otherwise ask once for the target and once
    per upstream, i.e. N extra meta RPCs per round. Caching is safe: the server only allows
    changing start_height on an **empty** table, so it never moves for a table being written.
    """
    if table_name in _start_height_cache:
        return _start_height_cache[table_name]
    meta = _block_table_meta(table_name)
    if meta is None:
        h = 0                       # L1 table / does not exist: no notion of height
    elif "start_height" not in meta:
        # Older blockdb-py swallows this field entirely (the vendored proto has no field 4, and
        # the hand-written dict copies only three keys); without it the only option is defaulting
        # to 0 -- which is exactly how a table with a non-zero start gets backfilled from 0: every
        # block is rejected by the server or, worse, the user believes it worked. Better to report
        # clearly before starting.
        raise RuntimeError(
            f"the installed blockdb-py cannot read a block table's start_height ({table_name}). "
            "The backfill start depends on it; without it we could only default to 0, and a table "
            "whose start is not 0 would have every block rejected by the server. "
            "Please upgrade blockdb-py and rerun.")
    else:
        h = int(meta.get("start_height") or 0)
    _start_height_cache[table_name] = h
    return h


def _online_start_height(table_name, *, wait_out_throttle=True) -> int:
    """Where a table's [online window] starts: **blocks below it can only be read a whole bundle
    at a time**. The server refuses to read them one block at a time (OutOfRange), so a block
    task whose source or required table has such a height fails every time.

    Only a chain's trace and event base tables have one. Everything else -> 0 = no such limit:
    other block tables, a plain L1 table, and an older blockdb-py that does not return the field
    (the server then refuses the blocks itself, as it did before this check existed).

    **Not cached**, unlike `_start_height`: the server moves it forward every few minutes (always
    to a bundle start), so it is asked again by every backfill, catch-up round and repair scan.
    """
    meta = _block_table_meta(table_name, wait_out_throttle=wait_out_throttle)
    return int((meta or {}).get("online_start_height") or 0)


def _chain_online_start(chain, *, wait_out_throttle=True):
    """The online start height of `chain`, and the table it was read from: below it, the
    pipeline only computes whole bundles.

    The height is a property of the chain, the same for all its tables, but BlockDB only reports
    it on the chain's trace, event and error_trace tables, so it is read from the trace table.
    Taking it from the pipeline's own upstream tables would see 0 whenever those are all user
    tables, and per-block work would then crawl through blocks older than a week, which only a
    bundle backfill should compute.
    """
    table = _chain_trace_table(chain, wait_out_throttle=wait_out_throttle)
    return _online_start_height(table, wait_out_throttle=wait_out_throttle), table


# How the server words its refusal of a block read below the online start height. The failure
# reaches a block task as BUILDER_IO_FAILED with this in the message; no code of its own.
BUNDLE_ONLY_REFUSAL = "below online start height"


def _is_bundle_only(msg) -> bool:
    """Did a block task fail because its block is below the online start height? Rerunning it
    as a block task can never succeed; only a bundle backfill computes that height."""
    return BUNDLE_ONLY_REFUSAL in str(msg or "")


def _split_at_online_start(ranges, online_start):
    """Split height ranges into (bundle_only, per_block): the parts below `online_start` and the
    parts at or above it."""
    old, live = [], []
    for lo, hi in ranges:
        if lo < online_start:
            old.append((lo, min(hi, online_start - 1)))
        if hi >= online_start:
            live.append((max(lo, online_start), hi))
    return old, live


def _backfill_calls(ranges, online_start, limit=5):
    """The `pipe.backfill(...)` calls that fill `ranges`, each widened to whole bundles below
    `online_start` and merged where they touch. At most `limit`, then a count of the rest."""
    merged = []
    for lo, hi in sorted(_bundle_aligned_range(lo, hi, online_start) for lo, hi in ranges):
        if merged and lo <= merged[-1][1] + 1:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    calls = [f"pipe.backfill({lo}, {hi})" for lo, hi in merged[:limit]]
    if len(merged) > limit:
        calls.append(f"... and {len(merged) - limit:,} more")
    return calls


def _print_bundle_only_holes(prefix, target, old, online_start, table):
    """Say that the holes `old`, below the online start height, are left for a bundle backfill.

    Block tasks there are refused every time, so update does not fill them; it carries on with the
    rest instead of stopping, but they pin the target's consensus height until they are filled."""
    blocks = sum(hi - lo + 1 for lo, hi in old)
    print(f"{prefix} ⚠ {blocks:,} unprocessed blocks are below the online start height "
          f"{online_start:,} of {table} (older than about a week). They can only be computed a "
          f"whole bundle at a time, so update leaves them alone, and the consensus height of "
          f"{target} stays below them until they are filled. Run a bundle backfill:", flush=True)
    for call in _backfill_calls(old, online_start):
        print(f"{prefix}     {call}", flush=True)


def _bundle_aligned_range(start, end, online_start):
    """Widen [start, end] so that neither end sits mid-bundle below `online_start`.

    Returns (start, end) unchanged when nothing has to move. Blocks below `online_start` only run
    as whole bundles, so a start below it must be a bundle's first block and an end below it a
    bundle's last block; at or above it any height is fine (those blocks run one at a time).
    """
    if start < online_start:
        start = bundle_height_range(_bundle_of(start))[0]
    if end < online_start:
        end = bundle_height_range(_bundle_of(end))[1]
    return start, end


def _widen_to_bundles(start, end, online_start, online_table, origin, ready, heights):
    """The backfill range [start, end] with each end below `online_start` moved to its bundle's
    edge, printing what moved and why. Unchanged when nothing has to move.

    Below the online start height only whole bundles can be computed, and the leftovers a mid-bundle
    start or end would leave there could never run as block tasks. Widening instead of refusing:
    the user does not have to know about bundles, and the extra blocks at the ends (999 at most on
    each side) are only computed again.

    When the pipeline's start height `origin` sits mid-bundle, the start still moves to that
    bundle's first block, below `origin`, so the bundle holding `origin` runs: BlockDB accepts a
    bundle write that reaches across a table's start height.

    The widened end can lie beyond `ready`, where upstream has no data yet: running that bundle
    would write the target empty there and mark it processed, so the end stops at the last whole
    bundle upstream has ready instead, and the call that runs the rest later is printed. ValueError
    when nothing is left to backfill.
    """
    lo, hi = _bundle_aligned_range(start, end, online_start)
    if (lo, hi) == (start, end):
        return start, end
    notes = []
    if lo < origin:
        notes.append(f"{lo:,} to {origin - 1:,} are below the start height {origin:,}; the "
                     f"bundle from {lo:,} runs whole so that {origin:,} is covered")
    later = None
    if hi > ready:
        slow = ", ".join(n for n, h in heights.items() if h == ready)
        bundle_lo = bundle_height_range(_bundle_of(end))[0]
        later = (f"the bundle [{bundle_lo:,}, {hi:,}] needs upstream up to {hi:,}, while {slow} "
                 f"is only ready up to {ready:,}; run pipe.backfill({bundle_lo}, {hi}) once it is")
        hi = bundle_lo - 1
        notes.append(f"the end stops at {hi:,}: {later}")
    if lo > hi:
        raise ValueError(
            f"nothing to backfill in [{start:,}, {end:,}] yet: below the online start height "
            f"{online_start:,} of {online_table} (older than about a week) only whole bundles "
            f"can be computed, and {later}.")
    extra = (start - lo if lo < start else 0) + (hi - end if hi > end else 0)
    more = f" (+{extra:,} blocks)" if extra else ""
    how = "widened" if lo <= start and hi >= end else "changed"
    again = " The extra blocks at the ends are simply computed again." if extra else ""
    print(f"[backfill] range {how} from [{start:,}, {end:,}] to [{lo:,}, {hi:,}]{more}: "
          f"below the online start height {online_start:,} of {online_table} (older than about "
          f"a week) only whole bundles of {BUNDLE_SIZE:,} blocks can be computed, so the range is "
          f"moved to bundle edges.{again}"
          + "".join(f" Note: {n}." for n in notes), flush=True)
    return lo, hi


_chain_block_table_cache = {}
_chain_trace_table_cache = {}


def _chain_registry_table(chain, field, what, cache, *, wait_out_throttle=True):
    """The `field` table of `chain` (e.g. block_tid), as BlockDB's chain registry
    (ChainMetaService) names it.

    The registry is the authority on which tables hold a chain's data; `chain.block.<chain>` and
    the like are only the naming convention it follows today. An unregistered chain raises
    instead of falling back to that convention: a guessed name would hide a chain that was never
    set up. The registry is maintained by hand and rarely changes, so the answer is cached for
    the process.
    """
    table = cache.get(chain)
    if table:
        return table
    import grpc
    from blockdb._grpc_client.blockdb import get_chain  # internal meta entry point

    try:
        meta = _retry_read(f"look up chain {chain} in the chain registry",
                           lambda: get_chain(chain), wait_out_throttle=wait_out_throttle)
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.NOT_FOUND:
            raise RuntimeError(
                f"chain {chain!r} is not in BlockDB's chain registry, so its {what} table is "
                f"unknown. The chain comes from the source table's chain_id; check that it is "
                f"right, or ask BlockDB to register the chain.") from e
        raise
    table = meta.get(field)
    if not table:
        raise RuntimeError(f"BlockDB's chain registry names no {what} table for chain {chain!r}")
    cache[chain] = table
    return table


def _chain_block_table(chain, *, wait_out_throttle=True):
    """The block table of `chain`, from the chain registry (see `_chain_registry_table`)."""
    return _chain_registry_table(chain, "block_tid", "block", _chain_block_table_cache,
                                 wait_out_throttle=wait_out_throttle)


def _chain_trace_table(chain, *, wait_out_throttle=True):
    """The trace table of `chain`, from the chain registry (see `_chain_registry_table`)."""
    return _chain_registry_table(chain, "trace_tid", "trace", _chain_trace_table_cache,
                                 wait_out_throttle=wait_out_throttle)


def _chain_block_label(chain):
    """The block table's name for messages. Never looks it up: some of these messages report
    that the lookup itself failed."""
    return _chain_block_table_cache.get(chain) or f"chain.block.{chain}"


def _fetch_block_triples(chain, start, end, *, wait_out_throttle=True):
    """scan the chain's block table (`_chain_block_table`) for the block triples in [start, end]
    (inclusive), ascending.

    Per-block catch-up submission needs `{id, height, timestamp}` triples; one scan fetches a small
    batch here (the caller splits by BATCH, do not pull too much at once). scan constraints:
    **no ORDER BY / LIMIT / semicolon**
    (otherwise `disallowed clause`), dotted table names need backticks, and the range goes in
    WHERE (block_height is indexed, so a range query has no row limit). Sorting happens
    client-side. The columns are block_id / block_height / block_timestamp.
    """
    from blockdb import NormalTable  # lazy import: a runtime dependency on blockdb-py

    table = _chain_block_table(chain, wait_out_throttle=wait_out_throttle)
    sql = (
        f"SELECT block_id, block_height, block_timestamp FROM `{table}` "
        f"WHERE block_height >= {int(start)} AND block_height <= {int(end)}"
    )
    rows = _retry_read(f"scan [{int(start):,}, {int(end):,}] of {table}",
                       lambda: NormalTable(table).scan(sql),
                       wait_out_throttle=wait_out_throttle)
    triples = [
        {
            "id": r.get("block_id"),
            "height": int(r.get("block_height")),
            "timestamp": r.get("block_timestamp"),
        }
        for r in rows
    ]
    triples.sort(key=lambda t: t["height"])  # scan forbids ORDER BY -> sort client-side
    return triples


def _triple_age_s(triple):
    """Seconds since a block's timestamp (None when it has none or cannot be read)."""
    try:
        return max(0.0, time.time() - _to_epoch_s(triple.get("timestamp")))
    except (TypeError, ValueError):
        return None


def _block_age_s(chain, height):
    """Seconds since block `height` of `chain.block.<chain>` (None when it has no row for it, its
    timestamp cannot be read, or the read fails).

    Best effort, with no wait on a throttled account: a bundle that is not old enough to be
    trusted only moves to the block stage, while a read that raised or waited here would stall a
    backfill that never needed `chain.block` before."""
    try:
        triples = _fetch_block_triples(chain, height, height, wait_out_throttle=False)
    except Exception:  # noqa: BLE001 -- an unknown age keeps the bundle, as before
        return None
    triple = next((t for t in triples if t.get("height") == height), None)
    return _triple_age_s(triple) if triple else None


def _fit_lookback(chain, lookback):
    """How many of the newest `lookback` blocks of `chain` a Subscribe can replay: the most whose
    first block is younger than SUBSCRIBE_MAX_LOOKBACK_S less SUBSCRIBE_LOOKBACK_SLACK_S, so a
    window the server accepts keeps every block. 0 when even the newest block is older than that
    (the subscription then starts live); `lookback` itself when it cannot tell, so a failed read
    never changes what is asked for.

    The server places a lookback the same way: it walks back from the highest block of
    `chain.block` and dates the first block of the window. Blocks it has no row for are skipped
    here, so the count always starts on a block it can date.
    """
    if lookback <= 0:
        return lookback
    try:
        covered = _covered_intervals(_chain_block_table(chain, wait_out_throttle=False),
                                     wait_out_throttle=False)
        # the highest end, not the last interval's: a rewritten height can leave a nested
        # single-height row that sorts last
        head = max((hi for _lo, hi in covered), default=0)
        if head <= 0:
            return lookback
        triples = _fetch_block_triples(chain, max(0, head - lookback + 1), head,
                                       wait_out_throttle=False)
    except Exception:  # noqa: BLE001 -- best effort: subscribe as asked
        return lookback
    if not triples:
        return lookback
    budget = SUBSCRIBE_MAX_LOOKBACK_S - SUBSCRIBE_LOOKBACK_SLACK_S
    fit = 0
    for t in sorted(triples, key=lambda t: t["height"], reverse=True):
        age = _triple_age_s(t)
        if age is None:
            return lookback
        if age > budget:
            break
        fit = head - t["height"] + 1
    return min(fit, lookback)


def _contiguous_triples(chain, start, end):
    """The triples of `[start, end]` from `chain.block.<chain>`, cut at the first missing height,
    so a batch never skips one. [] only if `start` itself is still missing after
    CHAIN_BLOCK_WAIT_S.

    Near the chain head `chain.block` can trail the source by a block: the source's consensus
    already includes the newest height while a scan of `chain.block` does not return it yet.
    Submitting whatever came back and counting the whole batch as done would silently leave that
    newest height as a hole, so the batch stops short and the missing height is picked up next
    batch, once chain.block has it.
    """
    deadline = time.monotonic() + CHAIN_BLOCK_WAIT_S
    while True:
        triples = _fetch_block_triples(chain, start, end)
        got = []
        for t in triples:
            if t["height"] != start + len(got):
                break
            got.append(t)
        if got or time.monotonic() >= deadline:
            return got
        time.sleep(CHAIN_BLOCK_POLL_S)


CHAIN_BLOCK_MISSING = "CHAIN_BLOCK_MISSING"   # failure code for a height chain.block has no row for


def _missing_msg(chain):
    return (f"{_chain_block_label(chain)} has no row for this height, so there is no block id "
            f"to submit")


def _batch_or_gap(chain, start, end, wait_s):
    """`(triples, gap_end)` for the backfill tail: the contiguous triples from `start`, or -- when
    `start` itself is missing after `wait_s` -- `([], gap_end)` with `gap_end` the last missing
    height in `[start, end]` (the one before the next row chain.block does have).

    Unlike catch-up, the backfill tail cannot stop and retry later: a height chain.block lacks has
    to be reported as a failure, or it silently goes missing from a run whose summary says
    everything was submitted. Only the batch at the very end of the range is worth waiting on --
    that is where chain.block trailing the source by a block shows up; a hole further down is not
    going to fill itself in a minute.
    """
    deadline = time.monotonic() + wait_s
    while True:
        triples = _fetch_block_triples(chain, start, end)
        got = []
        for t in triples:
            if t["height"] != start + len(got):
                break
            got.append(t)
        if got:
            return got, None
        if time.monotonic() >= deadline:
            return [], (triples[0]["height"] - 1) if triples else end
        time.sleep(CHAIN_BLOCK_POLL_S)


def _fetch_heights(chain, heights):
    """The chain.block triples of these (possibly scattered) heights, as {height: triple}; heights
    it still has no row for are left out."""
    wanted = set(heights)
    found = {}
    runs = []
    for h in sorted(wanted):
        if runs and h == runs[-1][1] + 1:
            runs[-1][1] = h
        else:
            runs.append([h, h])
    for lo, hi in runs:
        for c in range(lo, hi + 1, BATCH):
            for t in _fetch_block_triples(chain, c, min(hi, c + BATCH - 1)):
                if t["height"] in wanted:
                    found[t["height"]] = t
    return found


def _consensus_height(table_name, *, wait_out_throttle=True) -> int:
    """The table's processed [consensus height], asked of blockdb's `GetConsensusHeight` rpc.

    The server reads `<table>._height` itself: the right end of the first contiguous interval,
    stopping at the first gap, **and** that interval has to start at the table's `start_height`.
    Same consensus algorithm as blockdb-py's Subscribe: continue from consensus+1, so any gap is
    always filled and no block is missed (see docs/pipeline-plan.md §2).

    The server collapses "no consensus yet" into **0** -- never processed, or a coverage with a
    hole at the bottom (the first interval starts above the start block). That 0 is turned back
    into `start_height - 1` here, i.e. "nothing done from the start block onwards, the next block
    to do is the start block". It cannot be left at 0: for a table whose start is not 0 (see
    `_start_height`), 0 would be taken as "already processed up to 0" in the min and the range
    checks, making both the computed backfill range and "how far upstream got" wrong.

    Note this is stricter than taking the first interval's right end wherever that interval
    starts, which would read a bottom hole as processed. An upstream with a hole at the bottom
    reports "no consensus" and holds the downstream back until the
    hole is filled -- which is what the guarantee in `_source_latest_height` claims ("every source
    has data at that height") actually requires.

    Needs blockdb-py >= v0.1.32 (the rpc's wrapper).
    """
    # blockdb-py split BlockTable into EventTable and StateTable. Either will do
    # here: the consensus height is a property of the table's processing
    # progress, and the rpc behind it does not care which of the two it is.
    from blockdb import EventTable  # lazy import: a runtime dependency on blockdb-py

    table = EventTable(table_name)
    if not hasattr(table, "get_consensus_height"):
        raise RuntimeError(
            f"the installed blockdb-py cannot query a consensus height ({table_name}). "
            "The pipeline needs EventTable.get_consensus_height (blockdb-py >= v0.1.32). "
            "Please upgrade blockdb-py and rerun.")
    con = _retry_read(f"read the consensus height of {table_name}",
                      table.get_consensus_height,
                      wait_out_throttle=wait_out_throttle)
    if con == 0:
        return _start_height(table_name) - 1
    return int(con)


def _covered_intervals(table_name, *, wait_out_throttle=True):
    """**Every** processed interval of `<table>._height`, ascending by start: `[(start, end), ...]`.

    Each row is a closed height interval already submitted, with adjacent/overlapping ones merged
    into maximal intervals by the write side. Everything is pulled at once (`limit=0`): measured
    at 0.1s even when `token.token_transfer.eth._height` was fragmented into 9249 intervals, so
    paging is not worth it.

    Difference from `_consensus_height` (a single watermark from the server): that one stops at the
    first gap and cannot see past it, while filling blocks has to skip "the middle parts someone
    else already filled", which needs the full interval table -- so this one still reads `_height`
    directly, there being no rpc that hands out every interval.
    """
    from blockdb import NormalTable  # lazy import: a runtime dependency on blockdb-py

    rows = _retry_read(
        f"read {table_name}._height (all processed intervals)",
        lambda: NormalTable(f"{table_name}._height").find(
            filters="", order_by="block_height_start asc", limit=0),
        wait_out_throttle=wait_out_throttle)
    return sorted((int(r.get("block_height_start", 0)), int(r.get("block_height_end", 0)))
                  for r in rows)


def _missing_ranges(covered, lo, hi):
    """The heights in `[lo, hi]` (inclusive) **not covered by covered**, ascending: `[(lo, hi), ...]`.

    covered comes from `_covered_intervals` (unordered / overlapping / adjacent entries are fine,
    they are normalised here). This is the to-do list for filling blocks:
      - `_height` empty -> the whole `[lo, hi]` needs filling;
      - the smallest interval does not start at lo (a hole at the bottom, e.g. `[12518, ...]`) ->
        the first hole is `[lo, 12517]`; "the first interval's right end" would treat the bottom
        hole as processed;
      - a middle section already filled by someone else (a backfill or another update) -> it does
        not show up as a hole and is skipped entirely.
    """
    holes = []
    cur = lo
    for start, end in sorted(covered):
        if end < cur:            # entirely before what is already filled -> irrelevant
            continue
        if start > hi:           # already past the right bound -> nothing later matters
            break
        if start > cur:
            holes.append((cur, min(start - 1, hi)))
        cur = max(cur, end + 1)
        if cur > hi:
            return holes
    if cur <= hi:
        holes.append((cur, hi))
    return holes


def _assert_table_exists(table_name, role):
    """Raise straight away when a table does not exist (used as a pre-flight check).

    Why `_block_table_meta` alone is not enough: it returns None both for a **plain L1 table** and
    for a **table that does not exist at all** (`GetBlockTable` answers NOT_FOUND in both cases),
    so on its own a mistyped table name would silently be treated as an L1 table and then fail
    with PLUGIN_FAILED on every block or bundle. Hence the extra generic `GetTable` query to tell
    the two apart.
    """
    import grpc
    from blockdb._grpc_client.blockdb import get_table

    try:
        resp = _retry_read(f"check whether {table_name} exists", lambda: get_table(table_name))
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.NOT_FOUND:
            raise ValueError(
                f"{role} table does not exist: {table_name} (typo in the name, or not created yet?)"
            ) from None
        raise
    if not ((resp or {}).get("table") or {}).get("id"):
        raise ValueError(f"{role} table does not exist: {table_name} (typo in the name, or not created yet?)")


def _subscribe(subscribe_cls, tables, requires, lookback, readiness):
    """Open the subscription with the readiness this pipeline asked for.

    It is passed **explicitly either way** rather than left to the default, so the pipeline runs
    the user's function on exactly the announcement it was told to, whatever blockdb-py's own
    default is.

    An older blockdb-py, whose `Subscribe` still spells it `early_read` (or has neither), raises
    instead: `readiness` is a hard rename, and blockdb-py has to be upgraded together with blockx-py.
    """
    import inspect  # lazy: only used to inspect a signature
    params = inspect.signature(subscribe_cls.__init__).parameters
    if "requires" not in params or "lookback" not in params:
        raise RuntimeError(
            "Pipeline needs a blockdb-py whose Subscribe does the alignment itself "
            "(Subscribe(tables=..., requires=..., lookback=...)). The installed one is older -- "
            "it takes start_at and expects a separate Aligned. Upgrade blockdb-py.")
    if "readiness" not in params:
        raise RuntimeError(
            "Pipeline needs a blockdb-py whose Subscribe takes readiness=Committed/RowsReady. The "
            "installed one is older (early_read=...). Upgrade blockdb-py.")
    return subscribe_cls(tables=tables, requires=requires, lookback=lookback,
                         readiness=readiness)


def _split_bundle_range(start, end):
    """Split [start, end] (inclusive heights) into [whole bundles + the partial block ranges at
    each end].

    A whole bundle is one whose height range lies entirely inside [start, end] (run with the fast
    bundle task); the leftovers shorter than a bundle at the head/tail run as slow block tasks
    (see docs/pipeline-plan.md and the backfill split).

    Returns (full_bundles, block_ranges):
      - full_bundles: (first_bundle, last_bundle), inclusive; None when there is no whole bundle.
      - block_ranges: [(lo, hi), ...], a list of inclusive height ranges (possibly empty, one or
        two entries).
    """
    b_start = _bundle_of(start)
    b_end = _bundle_of(end)
    lo_of = lambda n: bundle_height_range(n)[0]
    hi_of = lambda n: bundle_height_range(n)[1]
    # If the bundle containing start does not begin at start, it is the head leftover and whole
    # bundles start from the next one
    first_full = b_start if lo_of(b_start) >= start else b_start + 1
    # If the bundle containing end does not finish at end, it is the tail leftover and whole
    # bundles stop at the previous one
    last_full = b_end if hi_of(b_end) <= end else b_end - 1

    if first_full > last_full:
        return None, [(start, end)]  # does not span a whole bundle -> run the range as blocks

    block_ranges = []
    full_lo, full_hi = lo_of(first_full), hi_of(last_full)
    if start < full_lo:
        block_ranges.append((start, full_lo - 1))   # head leftover
    if end > full_hi:
        block_ranges.append((full_hi + 1, end))      # tail leftover
    return (first_full, last_full), block_ranges


def _split_for_backfill(start, end, ready, online_start, age_s=None):
    """`_split_bundle_range`, except that the newest whole bundles go to the block ranges instead:
    those ending within BUNDLE_HEAD_MARGIN blocks of `ready` (how far upstream is ready), and
    those whose last block is younger than BUNDLE_HEAD_EXPORT_S.

    The newest heights of a table are not merged into its bundle yet, so a bundle ending there is
    not settled; and a bundle that filled only minutes ago has no lake file yet, so its bundle task
    would fail. Only bundles at or above `online_start` move: below it a block task is refused,
    so a bundle there stays a bundle.

    `age_s(height)` gives the seconds since that block (None when it cannot tell, which keeps the
    bundle a bundle); without it only the block margin applies.

    E.g. ready = end = 6,005: the bundle 5,001-6,000 ends 5 blocks short of it and runs block by
    block together with 6,001-6,005; with ready = end = 6,100 only 6,001-6,100 does, unless block
    6,000 is younger than BUNDLE_HEAD_EXPORT_S.
    """
    full, ranges = _split_bundle_range(start, end)
    if full is None:
        return full, ranges
    first, last = full
    while last >= first:
        lo, hi = bundle_height_range(last)
        if lo < online_start:
            break
        if hi <= ready - BUNDLE_HEAD_MARGIN:
            age = age_s(hi) if age_s is not None else None
            if age is None or age >= BUNDLE_HEAD_EXPORT_S:
                break
        last -= 1
    if last == full[1]:
        return full, ranges
    moved_lo = bundle_height_range(last + 1)[0]
    head = [r for r in ranges if r[1] < moved_lo]    # the leftover before the first whole bundle
    if head and head[-1][1] + 1 == moved_lo:         # no whole bundle left between them
        return None, [(head[-1][0], end)]
    return ((first, last) if last >= first else None), head + [(moved_lo, end)]


class _Deferred:
    """Heights realtime was told about but has not handed over yet, kept as bare ints once the
    in-memory event queue already holds REALTIME_BACKLOG_MAX events.

    An upstream writing a long range block by block emits one event per block, far faster than
    the chain itself (hood: ~100 a second against 10); keeping every event object, or handing
    every one to the event loop, is what drove memory up and a whole core busy. A height costs
    a few bytes here; its `{id, height, timestamp}` is read back from `chain.block` when a place
    frees up, lowest first. Thread-safe (the subscription thread adds, the main thread takes) and
    owned by `update`, so nothing is lost across resubscribes.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._heap = []
        self._set = set()

    def __len__(self):
        with self._lock:
            return len(self._set)

    def add(self, height):
        with self._lock:
            if height not in self._set:
                self._set.add(height)
                heapq.heappush(self._heap, height)

    def lowest(self):
        with self._lock:
            return self._heap[0] if self._heap else None

    def take(self, n, span):
        """Up to `n` lowest heights, all within `span` of the lowest (one chain.block read)."""
        out = []
        with self._lock:
            while self._heap and len(out) < n and (not out or self._heap[0] - out[0] < span):
                h = heapq.heappop(self._heap)
                self._set.discard(h)
                out.append(h)
        return out

    def put_back(self, heights):
        for h in heights:
            self.add(h)


class _Announcements:
    """Per recent height, the number of its newest announcement, so a realtime task can tell its
    block was replaced.

    Every block the subscription hands over takes the next number; a task is replaced once its
    height holds a larger number than its own. By order, not by block id: A -> B -> A must end on
    the second A, and a deferred height's id comes from chain.block, not from its event.

    `waiting` tells whether a height's newest announcement is not in a task yet, so the frontier
    does not pass a height whose older block gave way. Only the last KEEP heights are kept; a
    forgotten height is neither replaced nor waiting. Thread-safe: the subscription thread
    announces, the main thread hands over, the event loop asks.
    """

    KEEP = 10_000

    def __init__(self, keep=KEEP):
        self._lock = threading.Lock()
        self._keep = keep
        self._seq = 0
        # height -> [number of its newest announcement, newest number handed to a task (0: none)]
        self._heights = collections.OrderedDict()

    def announce(self, height) -> int:
        with self._lock:
            self._seq += 1
            self._heights.setdefault(height, [0, 0])[0] = self._seq
            self._heights.move_to_end(height)
            while len(self._heights) > self._keep:
                self._heights.popitem(last=False)
            return self._seq

    def latest(self, height):
        with self._lock:
            entry = self._heights.get(height)
            return entry[0] if entry else None

    def replaced(self, height, seq) -> bool:
        with self._lock:
            entry = self._heights.get(height)
            return entry is not None and entry[0] > seq

    def handed_over(self, height, seq):
        with self._lock:
            entry = self._heights.get(height)
            if entry is not None:
                entry[1] = max(entry[1], seq)

    def waiting(self, height) -> bool:
        """Whether the newest announcement of `height` is not in a task yet."""
        with self._lock:
            entry = self._heights.get(height)
            return entry is not None and entry[0] > entry[1]


class _HoleRepair:
    """The realtime phase's slow hole repair, on a background thread of its own (see
    docs/pipeline-plan.md §9).

    Holes appear behind realtime for reasons realtime cannot see: a subscription event dropped
    on the way, an upstream that filled a range hours late, a restart that lost what was in
    memory. Each one pins the target's consensus height and with it every downstream. Every
    REPAIR_SCAN_S this reads the target's `_height`, finds the heights never processed and fills
    them lowest first -- the lowest hole is the one pinning consensus.

    **Same speed rule as filling blocks** (BlockPacer): holes within the last 24h are filled at
    max(3x the block rate, 2 blocks/s), older ones at 2x the block rate, with as many blocks in
    flight as that takes at the measured latency -- but only in the places realtime leaves free
    under the pacer's limit, so realtime always comes first. A scan every minute. A hole that
    would take longer than REPAIR_MAX_S at its speed also gets a `pipe.backfill(...)` notice,
    quiet while it shrinks (being filled here or by a backfill) and repeated if it stops
    shrinking.

    **Why a thread of its own**: every read it makes (`_height`, upstream consensus,
    `chain.block`) is blocking, and realtime's main thread must do nothing but hand blocks to the
    event loop. The two share only the pacer (thread-safe) and `frontier`, an int realtime
    publishes (the lowest height it has not finished) so repair never touches what realtime is
    still working on. While a fresh subscription has handed over nothing yet, `frontier` is None:
    nobody knows where realtime will start, only that the replay begins at most `lookback` blocks
    below the head, so repair keeps that far below the upstream consensus. Anything going wrong in
    here is logged and retried later; it never reaches realtime.

    **It never gives a height up.** Realtime running proves the function and the pipeline work,
    so a height that keeps failing points at something else (blockdb briefly unable to read it,
    an upstream still missing the block) -- and whatever it is, a hole pins consensus for good.
    After REPAIR_SLOW_AFTER_SCANS failed scans in a row a height is retried only every
    REPAIR_SLOW_RETRY_S instead of every scan, with a ⚠ line on each failure so a person can look,
    until it goes through: blockdb can fail one block for the better part of an hour and then
    recover, and giving up would leave a hole long after it had.
    """

    def __init__(self, target, chain, origin, upstream_names, clock=time.monotonic, lookback=0):
        self.target = target
        self.chain = chain
        self.origin = origin
        self.upstream_names = upstream_names
        self.lookback = lookback           # how far below the head a fresh subscription replays from
        self.frontier = None               # published by realtime: the lowest height it has not finished (None: not known yet)
        self._clock = clock
        self._last_scan = clock()          # the first scan comes one interval after realtime starts (catch-up just ran)
        self._ranges = []                  # holes still to feed, ascending [(lo, hi), ...]
        self._buffer = []                  # triples fetched for the front of _ranges
        self._failed = {}                  # height -> (scans failed in a row, code, msg)
        self._failed_this_scan = set()     # skipped until the next scan
        self._slow = {}                    # height -> clock time of its next retry (failed REPAIR_SLOW_AFTER_SCANS scans in a row)
        self._big_blocks = None            # big-hole block count at the last notice/scan
        self._big_quiet = 0                # scans since the big holes last shrank or were announced
        self._old_blocks = None            # hole blocks below the online start height at the last notice
        self._old_quiet = 0                # scans since that notice
        self._announced = 0                # hole blocks at the last "filling ..." line (only new holes are announced)
        self._head = None                  # upstream height at the last scan, to tell a hole's age
        self._interval_s = None            # block interval at the last scan
        self._flying = {}                  # concurrent future -> height, repair blocks in flight
        self.filled = 0
        self._stop = threading.Event()
        self._thread = None

    # ---- pace ----
    def age_s(self, height):
        """Rough age of a height in seconds, from the head seen at the last scan (None if unknown)."""
        if self._head is None or not self._interval_s:
            return None
        return max(0, self._head - height) * self._interval_s

    def due(self) -> bool:
        return self._clock() - self._last_scan >= REPAIR_SCAN_S

    # ---- the background thread ----
    def start(self, pacer, trigger_sources, make_handler):
        """Start the repair thread (once per update run; it outlives resubscribes)."""
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, args=(pacer, trigger_sources, make_handler),
            name="blockx-hole-repair", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _run(self, pacer, trigger_sources, make_handler):
        engine = _LoopThread.get()
        gate = SlotGate()
        while not self._stop.is_set():
            try:
                self._turn(pacer, engine, gate, trigger_sources, make_handler)
            except Exception as e:  # noqa: BLE001 -- repair must never take anything down
                print(f"[update][repair] {type(e).__name__}: {e}; carrying on", flush=True)
                self._stop.wait(REPAIR_FALLBACK_GAP_S)

    def _turn(self, pacer, engine, gate, trigger_sources, make_handler):
        """Collect finished blocks, rescan when due, and top the repair blocks in flight up to what
        the hole's speed needs -- within the places realtime leaves free."""
        for fut in [f for f in self._flying if f.done()]:
            height = self._flying.pop(fut)
            if not fut.cancelled():
                _h, ok, code, msg, _w = fut.result()
                self.on_result(height, ok, code, msg)
        if self.due():
            self.scan(self.frontier, pacer.interval_s, pacer.rate_for)
        while True:
            front = self._front()
            if front is None:
                break
            want = pacer.limit_for(self.age_s(front))
            if len(self._flying) >= want or pacer.in_flight >= pacer.limit:
                break
            triple = self.next_triple()
            if triple is None:
                break
            # attempt-count retries, no time budget: a failure goes back to the next scan
            fut = engine.spawn(_run_one_block_async(
                triple, trigger_sources, make_handler, DEFAULT_BLOCK_RETRY, None, gate, None,
                pacer))
            self._flying[fut] = triple["height"]
        if self._flying:
            concurrent.futures.wait(list(self._flying), timeout=0.5,
                                    return_when=concurrent.futures.FIRST_COMPLETED)
            if self._stop.is_set():
                for fut in self._flying:
                    fut.cancel()        # found again by the next scan of the next run
        elif self._ranges or self._buffer:
            self._stop.wait(0.5)        # realtime is using every place: look again shortly
        else:
            self._stop.wait(max(0.5, REPAIR_SCAN_S - (self._clock() - self._last_scan)))

    def _front(self):
        """The next height to repair, without taking it (None when nothing is queued)."""
        if self._buffer:
            return self._buffer[0]["height"]
        return self._ranges[0][0] if self._ranges else None

    # ---- finding holes ----
    def scan(self, frontier, interval_s, rate_for=None):
        """Find the holes below `frontier` (the lowest height realtime has not finished; None while
        a fresh subscription has handed over nothing), queue them all lowest first and announce
        the ones too big for their speed (`rate_for(age_s)`, blocks/s -- the pacer's). A failing
        read skips this round with one line."""
        self._last_scan = self._clock()
        self._failed_this_scan.clear()
        settle = (math.ceil(REPAIR_SETTLE_S / interval_s) if interval_s
                  else REPAIR_SETTLE_FALLBACK_BLOCKS)
        try:
            ready = min(_upstream_heights(self.upstream_names, wait_out_throttle=False).values())
            if frontier is None:
                # The subscription replays from `lookback - 1` below each table's chain head, and
                # the head is at or above `ready`: everything up to `ready - lookback` is clear of it.
                top = ready - max(settle, self.lookback)
            else:
                top = min(ready, frontier - 1) - settle
            self._head, self._interval_s = ready, interval_s
            if top < self.origin:
                return
            holes = self._find_holes(top)
            online_start, online_table = _chain_online_start(self.chain, wait_out_throttle=False)
            old, holes = _split_at_online_start(holes, online_start)
        except Exception as e:  # noqa: BLE001 -- a failed look must not take anything down
            print(f"[update][repair] could not scan {self.target}._height this round "
                  f"({type(e).__name__}: {e}); trying again in {int(REPAIR_SCAN_S // 60)} minutes",
                  flush=True)
            return

        self._notice_bundle_only(old, online_start, online_table)
        # heights on the slow schedule stay out of the queue until their retry is due
        self._ranges = [r for lo, hi in holes for r in self._without_waiting(lo, hi)]
        flying = set(self._flying.values())
        self._buffer = []
        if flying:     # heights already on their way stay out of this round's queue
            self._ranges = [r for lo, hi in self._ranges for r in self._without(lo, hi, flying)]
        rate = rate_for or (lambda age: 1.0)
        speed = lambda lo: rate(self.age_s(lo)) or 1.0
        todo = sum(hi - lo + 1 for lo, hi in self._ranges)
        if todo > self._announced:      # only new holes are worth a line; shrinking is progress
            head = ", ".join(f"[{lo:,}, {hi:,}]" for lo, hi in self._ranges[:3])
            more = f" ... {len(self._ranges):,} in all" if len(self._ranges) > 3 else ""
            print(f"[update][repair] {todo:,} unprocessed blocks behind realtime: {head}{more}; "
                  f"filling them at up to {speed(self._ranges[0][0]):.1f} blocks/s, lowest first",
                  flush=True)
        self._announced = todo
        big = [(lo, hi) for lo, hi in self._ranges if (hi - lo + 1) / speed(lo) > REPAIR_MAX_S]
        self._notice_big(big, lambda lo, hi: (hi - lo + 1) / speed(lo))

    def _find_holes(self, top):
        """The heights in [origin, top] never processed: the gaps in the target's `_height`."""
        return _missing_ranges(
            _covered_intervals(self.target, wait_out_throttle=False), self.origin, top)

    def _waiting(self):
        """Heights on the slow schedule whose next retry is not due yet."""
        now = self._clock()
        return {h for h, due in self._slow.items() if due > now}

    def _without_waiting(self, lo, hi):
        return self._without(lo, hi, self._waiting())

    @staticmethod
    def _without(lo, hi, skip):
        cur = lo
        for h in sorted(x for x in skip if lo <= x <= hi):
            if h > cur:
                yield (cur, h - 1)
            cur = h + 1
        if cur <= hi:
            yield (cur, hi)

    def _notice_bundle_only(self, old, online_start, table):
        """Say which holes repair leaves alone: the ones below the online start height, where a
        block task is refused every time. Once per change, repeated every REPAIR_RENOTICE_SCANS
        scans while they stay, since they pin the consensus height until a backfill fills them."""
        blocks = sum(hi - lo + 1 for lo, hi in old)
        if not blocks:
            self._old_blocks, self._old_quiet = None, 0
            return
        if blocks == self._old_blocks:
            self._old_quiet += 1
            if self._old_quiet < REPAIR_RENOTICE_SCANS:
                return
        self._old_blocks, self._old_quiet = blocks, 0
        _print_bundle_only_holes("[update][repair]", self.target, old, online_start, table)

    def _notice_big(self, big, seconds_for):
        """Announce holes too big for this pace; stay quiet while they shrink, repeat when they
        stop shrinking for REPAIR_RENOTICE_SCANS scans."""
        blocks = sum(hi - lo + 1 for lo, hi in big)
        if not blocks:
            self._big_blocks, self._big_quiet = None, 0
            return
        shrinking = self._big_blocks is not None and blocks < self._big_blocks
        first = self._big_blocks is None
        self._big_blocks = blocks
        if shrinking:
            self._big_quiet = 0
            return
        if not first:
            self._big_quiet += 1
            if self._big_quiet < REPAIR_RENOTICE_SCANS:
                return
        self._big_quiet = 0
        took = sum(seconds_for(lo, hi) for lo, hi in big)
        print(f"[update][repair] ⚠ {len(big):,} hole(s), {blocks:,} blocks in all: filling them "
              f"here would take ~{_fmt_duration(took)}. "
              f"update keeps filling them slowly, but a bundle backfill is much faster "
              f"(update stays quiet while they shrink):", flush=True)
        for lo, hi in big[:5]:
            print(f"[update][repair]     pipe.backfill(start={lo}, end={hi})", flush=True)
        if len(big) > 5:
            print(f"[update][repair]     ... and {len(big) - 5:,} more", flush=True)

    # ---- feeding blocks ----
    def next_triple(self):
        """The next block to repair, or None when there is nothing (left) to do this round."""
        while not self._buffer and self._ranges:
            lo, hi = self._ranges[0]
            top = min(hi, lo + REPAIR_FETCH - 1)
            try:
                triples = _fetch_block_triples(self.chain, lo, top, wait_out_throttle=False)
            except Exception as e:  # noqa: BLE001 -- skip this round, the next scan finds it again
                print(f"[update][repair] could not read {_chain_block_label(self.chain)} "
                      f"[{lo:,}, {top:,}] "
                      f"({type(e).__name__}: {e}); retrying next scan", flush=True)
                self._ranges = []
                return None
            found = {t["height"] for t in triples}
            skip = self._waiting() | self._failed_this_scan
            for h in range(lo, top + 1):
                if h not in found and h not in skip:
                    self._record_failure(
                        h, "NO_BLOCK", f"{_chain_block_label(self.chain)} has no block at this height "
                        f"although upstream reports it processed -- upstream is missing data there, "
                        f"or it is a reorg orphan")
            self._buffer = [t for t in triples if t["height"] not in skip]
            self._ranges[0] = (top + 1, hi)
            if top >= hi:
                self._ranges.pop(0)
        return self._buffer.pop(0) if self._buffer else None

    def on_result(self, height, ok, code, msg):
        if ok:
            self.filled += 1
            failed = self._failed.pop(height, None)
            if self._slow.pop(height, None) is not None:
                print(f"[update][repair] height {height:,} finally filled after "
                      f"{failed[0] + 1 if failed else '?'} attempts", flush=True)
            if not self._ranges and not self._buffer and not self._failed and not self._flying:
                print(f"[update][repair] all known holes filled ({self.filled:,} blocks repaired "
                      f"so far this run)", flush=True)
            return
        self._record_failure(height, code, msg)

    def _record_failure(self, height, code, msg):
        """Count a failed scan for a height; from REPAIR_SLOW_AFTER_SCANS on, put it on the slow
        schedule (retried every REPAIR_SLOW_RETRY_S, forever) and say so on every failure."""
        self._failed_this_scan.add(height)
        n = self._failed.get(height, (0,))[0] + 1
        self._failed[height] = (n, code, msg)
        if n < REPAIR_SLOW_AFTER_SCANS:
            return
        self._slow[height] = self._clock() + REPAIR_SLOW_RETRY_S
        detail = f": {msg}" if msg else ""
        every = _fmt_duration(REPAIR_SLOW_RETRY_S)
        if n == REPAIR_SLOW_AFTER_SCANS:
            print(f"[update][repair] ⚠ height {height:,} failed {n} scans in a row ({code}{detail}). "
                  f"It stays a hole in {self.target} (and pins its consensus height) until it goes "
                  f"through; retrying it every {every} from now on. Realtime running means the "
                  f"function itself works, so look at what this block reads (blockdb, upstream).",
                  flush=True)
        else:
            print(f"[update][repair] ⚠ height {height:,} still failing after {n} attempts "
                  f"({code}{detail}); next retry in {every}", flush=True)


class _DroppedRepair(_HoleRepair):
    """The hole repair of a target without `_height` (an L1 or time table): it fills the height
    ranges the subscription dropped (see _BacklogWatch) instead of the gaps in `_height`.

    A source far behind the others makes the subscription stop holding heights it cannot align
    yet (blockdb-py caps what it holds) and hand them over as ranges. A block target finds those
    heights again in its own `_height`; this target has none, so the ranges are the only record of
    them -- kept in memory, and filled once every upstream has reached them, at the same speed and
    under the same rules as the block-target repair (lowest first, only in the places realtime
    leaves free, never giving a height up). Lost on a restart: the warning prints the
    `pipe.backfill(...)` for each range so a person can still run it then.
    """

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        self._pending = []                 # ascending, merged [(lo, hi), ...] still to fill
        self._pending_lock = threading.Lock()

    def add(self, ranges):
        """Queue dropped ranges (called by realtime's thread; this one fills them)."""
        with self._pending_lock:
            self._pending = _merge_ranges(self._pending + [tuple(r) for r in ranges])

    def pending(self):
        with self._pending_lock:
            return list(self._pending)

    def scan(self, frontier, interval_s, rate_for=None):
        if not self.pending():         # nothing dropped: no reads at all (the common case)
            self._last_scan = self._clock()
            self._ranges, self._buffer = [], []
            return
        super().scan(frontier, interval_s, rate_for)

    def _find_holes(self, top):
        lo_bound = self.origin
        with self._pending_lock:
            return [(max(lo, lo_bound), min(hi, top)) for lo, hi in self._pending
                    if max(lo, lo_bound) <= min(hi, top)]

    def on_result(self, height, ok, code, msg):
        if ok:
            with self._pending_lock:
                self._pending = _without_height(self._pending, height)
        super().on_result(height, ok, code, msg)


class _BacklogWatch:
    """Realtime's eye on what the subscription holds back and drops (blockdb-py `Subscribe.backlog()`
    / `take_dropped()`), for the life of an update run -- across resubscribes.

    A height is processed only once every source has it. When one source is far behind -- still
    backfilling, 500M blocks back on address_used_chain.arb (2026-10) -- the subscription used to
    hold every block of the others until the process ran out of memory, having processed nothing
    and said nothing. blockdb-py now caps what it holds and drops the rest as height ranges; this
    is where that becomes visible and gets filled:

    - **Warned** on stderr as soon as heights are dropped at the cap, and every BACKLOG_WARN_S while
      it goes on: who is behind and by how much, what was dropped, and what to do (backfill the
      lagging source first; the `pipe.backfill(...)` for a big gap). One line when it is over.
    - **Filled** once the lagging source catches up: a block target's hole repair finds the dropped
      heights in `_height` by itself (the same reconciliation also covers a source that caught up
      by bundle writes, which emit no events); a target without `_height` is handed the ranges
      (`_DroppedRepair`).
    - Heights a source **skipped** (an event lost on the way, a bundle write) are dropped too once
      nothing can complete them; they go the same way, with a plain line rather than a warning.

    It never stops realtime and never raises: the process stays up, which is the point.
    """

    def __init__(self, target, sources, requires=(), repair=None, *, has_height=True,
                 clock=time.monotonic):
        self.target = target
        self.sources = list(sources)
        self.requires = list(requires)
        self.repair = repair
        self.has_height = has_height
        self._clock = clock
        self.dropped = []                  # every range dropped this run, merged (for the warning)
        self._sub = None                   # the subscription the counters below belong to
        self._cap_seen = 0
        self._skip_seen = 0
        self._last_check = None
        self._capping_at = None            # last time heights were dropped at the cap
        self._warned_at = None             # last warning; None = not warning
        self._skipped = 0                  # skipped heights not announced yet
        self._skip_said_at = None

    @property
    def lagging(self) -> bool:
        """True while the "a source is far behind" warning stands."""
        return self._warned_at is not None

    def check(self, sub):
        now = self._clock()
        if self._last_check is not None and now - self._last_check < BACKLOG_CHECK_S:
            return
        self._last_check = now
        if not hasattr(sub, "backlog"):
            return                         # an older blockdb-py: it holds without a cap, nothing to read
        if sub is not self._sub:           # a resubscribe starts the counters over
            self._sub, self._cap_seen, self._skip_seen = sub, 0, 0
        ranges = sub.take_dropped()
        if ranges:
            # for the warning only (the repair keeps its own), so a long run keeps the latest
            self.dropped = _merge_ranges(self.dropped + [tuple(r) for r in ranges])[-1000:]
            if self.repair is not None and hasattr(self.repair, "add"):
                self.repair.add(ranges)
        b = sub.backlog()
        at_cap = b.get("dropped_at_cap", 0)
        skipped = b.get("dropped_blocks", 0) - at_cap
        cap_new, self._cap_seen = at_cap - self._cap_seen, at_cap
        skip_new, self._skip_seen = skipped - self._skip_seen, skipped

        if cap_new > 0:
            self._capping_at = now
            if self._warned_at is None or now - self._warned_at >= BACKLOG_WARN_S:
                self._warned_at = now
                self._warn(b)
        elif self._warned_at is not None and now - self._capping_at >= BACKLOG_WARN_S:
            self._warned_at = None
            print(f"[update][realtime] the upstream tables are level again: nothing dropped for "
                  f"{_fmt_duration(BACKLOG_WARN_S)}. {self._dropped_blocks():,} blocks were dropped "
                  f"while one lagged; {self._who_fills()}.", flush=True)

        if skip_new > 0:
            self._skipped += skip_new
        if self._skipped and (self._skip_said_at is None
                              or now - self._skip_said_at >= SKIPPED_NOTICE_S):
            self._skip_said_at = now
            print(f"[update][realtime] {self._skipped:,} height(s) a source skipped (an event lost "
                  f"on the way, or a range written as bundles) could not be aligned; "
                  f"{self._who_fills()}.", flush=True)
            self._skipped = 0

    def _dropped_blocks(self):
        return sum(hi - lo + 1 for lo, hi in self.dropped)

    def _who_fills(self):
        if self.has_height:
            return "the hole repair fills them once every upstream has reached them"
        if self.repair is not None:
            return ("they are filled from memory once every upstream has reached them "
                    "(lost if this process restarts first)")
        return "nothing fills them here: run pipe.backfill(...) for them"

    def _warn(self, b):
        err = sys.stderr
        seen = b.get("seen") or {}
        try:
            heights = _upstream_positions(self.sources, self.requires, seen)
        except Exception:  # noqa: BLE001 -- a warning must not take realtime down
            heights = {}
        if len(heights) >= 2:
            top = max(heights.values())
            lag_name, lag_height = min(heights.items(), key=lambda kv: kv[1])
            parts = ", ".join(f"{n}={h:,}" for n, h in heights.items())
            print(f"[update][realtime] ⚠ {lag_name} is {top - lag_height:,} blocks behind the "
                  f"other upstream tables of {self.target} ({parts}).", file=err, flush=True)
        else:   # nothing readable right now: fall back to what each source delivered
            seen = {t: lo_hi[1] for t, lo_hi in seen.items() if lo_hi}
            lag_name = min(seen, key=seen.get) if seen else "an upstream table"
            lag_height = seen.get(lag_name, 0) if seen else 0
            print(f"[update][realtime] ⚠ {lag_name} is far behind the other upstream tables of "
                  f"{self.target}.", file=err, flush=True)
        head = ", ".join(f"[{lo:,}, {hi:,}]" for lo, hi in self.dropped[:3])
        more = f" ... {len(self.dropped):,} ranges in all" if len(self.dropped) > 3 else ""
        print(f"[update][realtime]   A height is processed only once every source has it, so "
              f"nothing above {lag_height:,} can be processed until {lag_name} catches up. To keep "
              f"memory bounded the subscription no longer holds those heights: "
              f"{self._dropped_blocks():,} blocks dropped so far ({head}{more}).", file=err, flush=True)
        print(f"[update][realtime]   What to do: backfill {lag_name} first. Once it has caught up, "
              f"{self._who_fills()}; for a large gap it is much faster to run:", file=err, flush=True)
        for lo, hi in self.dropped[:5]:
            print(f"[update][realtime]     pipe.backfill(start={lo}, end={hi})", file=err, flush=True)
        if len(self.dropped) > 5:
            print(f"[update][realtime]     ... and {len(self.dropped) - 5:,} more", file=err, flush=True)


def _merge_ranges(ranges):
    """Ascending, merged (overlapping and adjacent joined) copy of `[(lo, hi), ...]`."""
    out = []
    for lo, hi in sorted(ranges):
        if out and lo <= out[-1][1] + 1:
            out[-1] = (out[-1][0], max(out[-1][1], hi))
        else:
            out.append((lo, hi))
    return out


def _without_height(ranges, h):
    """`ranges` (ascending, merged) with height `h` taken out."""
    out = []
    for lo, hi in ranges:
        if lo <= h <= hi:
            if lo < h:
                out.append((lo, h - 1))
            if h < hi:
                out.append((h + 1, hi))
        else:
            out.append((lo, hi))
    return out


class _Ticker:
    """Time-based print gate: lets at most one call through per interval seconds (the first call
    always passes).

    A catch-up batch (BATCH=300 blocks) can finish in seconds, so printing per batch floods the
    output, and printing per block in realtime is worse. This keeps update's progress down to
    roughly one line every few seconds.
    """

    def __init__(self, interval=PROGRESS_INTERVAL_S):
        self.interval = interval
        self._last = 0.0

    def due(self) -> bool:
        now = time.monotonic()
        if now - self._last >= self.interval:
            self._last = now
            return True
        return False


def _print_submit_caveat(target):
    """Say it up front: every number in the progress lines below is **submission** progress, not
    persistence progress.

    Same point the backfill summary (`BackfillResult.__str__`) makes: a successful task only means
    the worker accepted the work, and writing happens asynchronously in the background. update
    runs for a long time and users mostly watch the progress lines, so this has to be said once in
    the header, otherwise "submitted up to height X" easily reads as "the data is at X".
    """
    print("[update] ⚠ \"submitted\" in the progress below means the task was dispatched and "
          "accepted by a worker, not that the data is in the table:", flush=True)
    print("[update]   writing happens asynchronously in the background and becomes queryable a "
          "while after submission.", flush=True)
    print(f"[update]   For real progress, open {target}'s _write table in the frontend.", flush=True)


def _print_update_header(target, source_names, holes, latest, requires=None, origin=0):
    """Before update starts, lay out the [current height distribution] (especially the "we have to
    fill from the very beginning" trap).

    holes are the pending ranges computed by `_missing_ranges`. When the target table is empty or
    its `_height` has a hole at the bottom, the first hole starts at `origin` (the start height,
    see `_start_height`), which means catch-up will fill block by block from the beginning -- very
    slow for large volumes, and users must know that before deciding whether to run a fast bundle
    backfill with pipe.backfill(...) first.
    """
    todo = sum(hi - lo + 1 for lo, hi in holes)
    print("=" * 56, flush=True)
    print(f"[update] target = {target}", flush=True)
    print(f"[update] source = {', '.join(source_names)}", flush=True)
    if requires:
        print(f"[update] requires = {', '.join(requires)} (strict dependency: heights where it is not ready are skipped)",
              flush=True)
    print(f"[update] latest source consensus height = {latest:,}", flush=True)
    if origin:
        print(f"[update] start height = {origin:,} (anything lower does not exist by definition and is not filled)", flush=True)
    if not holes:
        print("[update] the target has no holes within that height range -> skipping [fill blocks], going straight to [realtime]", flush=True)
        _print_submit_caveat(target)
        print("=" * 56, flush=True)
        return
    head = ", ".join(f"[{lo:,}, {hi:,}]" for lo, hi in holes[:3])
    more = f" ... and {len(holes):,} ranges in total" if len(holes) > 3 else ""
    print(f"[update] holes to fill in the target: {head}{more}, {todo:,} blocks in total", flush=True)
    print(f"[update] fill starts at {holes[0][0]:,}"
          f" (= the first height not covered by the target's `_height` from start height {origin:,};"
          f" fully covered ranges are skipped)", flush=True)
    print(f"[update] starting with the [fill blocks] phase (block by block; how many run at once "
          f"follows the chain -- one at a time on a slow chain, more on a fast one), rescanning "
          f"`_height` every {RESCAN_S}s (blocks someone else backfilled are skipped automatically), "
          f"then switching to [realtime]. If catching up looks like it will take long, a line "
          f"below suggests a bundle backfill.", flush=True)
    _print_submit_caveat(target)
    print("=" * 56, flush=True)


def _print_catch_up_progress(cursor, done, total, t0, pace=None):
    """catch-up progress: how far submission got, how much is left this round, rate + ETA (called
    through _Ticker's throttling).

    `cursor` is the **local cursor** (how far submission got), not the height registered in
    `_height` -- hence the wording "submitted up to" rather than "filled up to"; for persistence
    progress see the `_write` table mentioned by `_print_submit_caveat`.
    """
    elapsed = time.monotonic() - t0
    line = (f"[update][fill] submitted up to height {cursor:,}"
            f" ({done:,} blocks submitted this run, {total:,} pending this round)")
    if done > 0 and elapsed > 0 and total > 0:
        rate = done / elapsed
        line += (f" | {min(done / total, 1) * 100:.1f}%"
                 f" | elapsed {_fmt_duration(elapsed)}"
                 f" | ETA {_fmt_duration(max(0, total - done) / rate)}"
                 f" | ~{rate:.1f} block/s")
    if pace:
        line += f" | {pace}"
    print(line, flush=True)


def _print_backfill_hint(remaining, speed, interval_s, lo, hi):
    """Catching up block by block looks slow: suggest a bundle backfill for the range, and say
    that update keeps going regardless (see docs/pipeline-plan.md §9)."""
    net = speed - 1 / interval_s
    how_long = (f"about {_fmt_duration(remaining / net)} to catch up" if net > 0
                else "not gaining on the chain at all")
    print(f"[update][fill] ⚠ {remaining:,} blocks still to fill: at ~{speed:.1f} block/s against a "
          f"block every {interval_s:.1f}s, that is {how_long}. A bundle backfill is much faster "
          f"-- run it in another notebook:", flush=True)
    print(f"[update][fill]     pipe.backfill(start={lo}, end={hi})", flush=True)
    print("[update][fill]   update keeps filling meanwhile, and skips whatever the backfill has "
          "written at its next `_height` rescan.", flush=True)


def _print_tail_progress(done, total, start):
    """Progress of the head/tail block ranges (one line per small batch, with elapsed / ETA / rate),
    reusing the bundle duration format."""
    elapsed = time.monotonic() - start
    line = f"[backfill] tail blocks {done}/{total}"
    if done > 0 and elapsed > 0 and total > 0:
        rate = done / elapsed
        eta = (total - done) / rate
        line += (f" | {done / total * 100:.1f}%"
                 f" | elapsed {_fmt_duration(elapsed)}"
                 f" | ETA {_fmt_duration(eta)}"
                 f" | ~{rate:.1f} block/s")
    print(line, flush=True)


@dataclass
class BackfillResult:
    """Result of pipe.backfill: the whole-bundle stage's BackfillSummary plus the head/tail block
    stage's statistics."""

    bundle_summary: object = None          # the BackfillSummary of backfill_block_bundles (None when there is no whole bundle)
    tail_done: int = 0                     # successful blocks in the head/tail block stage
    tail_failures: Optional[list] = None   # [(height, code, msg), ...]
    tail_written_rows: int = 0             # rows persisted by the head/tail block stage
    start: Optional[int] = None      # the height range of this backfill (for the summary)
    end: Optional[int] = None
    target_table: Optional[str] = None     # which table was written (the summary points here for real progress)
    retry_rounds: int = 0                  # how many automatic retry rounds ran at the end (0 = nothing failed)
    retry_recovered_blocks: int = 0        # how many blocks the retries recovered
    wall_seconds: float = 0.0              # total duration (bulk stage, per-block stage and final retries)
    mode: str = DIRECT                     # the write mode of this run (see Pipeline.backfill)
    # heights a comparing mode could not compare -- the block-by-block part: if_changed wrote them
    # directly, verify_only did not run them
    uncompared_ranges: Optional[list] = None
    # BLOCKDB_DEBUG was on: nothing was written; a comparing mode compared without writing
    debug: bool = False

    @property
    def ok(self) -> bool:
        bundle_ok = self.bundle_summary is None or self.bundle_summary.ok
        return bundle_ok and not (self.tail_failures or [])

    @property
    def mismatched_ranges(self) -> list:
        """The height ranges a comparing mode found different from the table, ascending, adjacent
        bundles merged: [(lo, hi), ...]. if_changed rewrote them, verify_only left them as they
        were."""
        out = []
        for n in sorted(getattr(self.bundle_summary, "mismatched_bundles", None) or []):
            lo, hi = bundle_height_range(n)
            if out and out[-1][1] == lo - 1:
                out[-1] = (out[-1][0], hi)
            else:
                out.append((lo, hi))
        return out

    @property
    def is_matched(self):
        """True: every height was compared and matched the table. False: some bundle differed.
        None: a direct run, or some heights were not compared (block-by-block part, failures,
        bundles the worker returned no comparison for)."""
        if self.mode == DIRECT:
            return None
        if self.mismatched_ranges:
            return False
        if (self.uncompared_ranges or self.failed_ranges or self.bundle_summary is None
                or getattr(self.bundle_summary, "uncompared_bundles", None)):
            return None
        return True

    @property
    def written_rows(self) -> int:
        """Total rows persisted = the bundle stage + the head/tail block stage."""
        bundle_written = getattr(self.bundle_summary, "written_rows", 0) if self.bundle_summary else 0
        return int(bundle_written) + int(self.tail_written_rows)

    @property
    def done_blocks(self) -> int:
        """Number of successful [blocks]: each bundle of the bulk stage counts as BUNDLE_SIZE
        blocks, plus the per-block stage."""
        ok_bundles = getattr(self.bundle_summary, "succeeded", 0) if self.bundle_summary else 0
        return int(ok_bundles) * BUNDLE_SIZE + int(self.tail_done)

    @property
    def failed_ranges(self) -> list:
        """The failed [height ranges], ascending: [(lo, hi, code, message), ...].

        Failures from both stages are expressed as heights so users can rerun them directly with
        `pipe.backfill(start=lo, end=hi)` -- the API takes heights, not bundle numbers.
        """
        out = []
        details = getattr(self.bundle_summary, "failure_details", None) or []
        for d in details:
            lo, hi = bundle_height_range(d.bundle_id)
            out.append((lo, hi, d.code, d.message))
        # Per-block failures: sort by height and merge contiguous runs (only within the same code,
        # so different causes are not lumped together)
        for height, code, msg in sorted(self.tail_failures or []):
            if out and out[-1][1] == height - 1 and out[-1][2] == code:
                lo, _hi, c, m = out[-1]
                out[-1] = (lo, height, c, m)
            else:
                out.append((height, height, code, msg))
        out.sort(key=lambda r: r[0])
        return out

    def __str__(self) -> str:
        """One summary for the whole run (printed automatically when backfill ends, so users need
        no print of their own).

        The bulk stage and the per-block stage are reported in one table, and every failure is
        listed as a height range with its code, what the code means, and the `pipe.backfill(...)`
        call that reruns it.

        The wording always says "submitted", never "succeeded": a successful task only means the
        worker accepted the work and the write job was dispatched, while persistence happens
        asynchronously, so the data may not be in the table at this instant. Hence the closing
        pointer to where real progress can be seen (the `_write` table on the frontend table page),
        so nobody treats this summary as proof that the data is complete. It deliberately does not
        point at `._height` / `._bundle` -- those are internal bookkeeping tables and not a
        recommended interface.
        """
        span = (f"[{self.start:,}, {self.end:,}], "
                f"{self.end - self.start + 1:,} blocks"
                if self.start is not None and self.end is not None else "")
        failed = self.failed_ranges
        n_failed_blocks = sum(hi - lo + 1 for lo, hi, _c, _m in failed)

        lines = ["=" * 56]
        lines.append(f"[backfill] summary {'✓ everything submitted' if self.ok else '✗ some submissions failed'}"
                     + (f" | range {span}" if span else ""))
        if self.mode == VERIFY_ONLY:
            lines.append(f"  took {_fmt_duration(self.wall_seconds)}")
        elif self.debug:
            lines.append(f"  took {_fmt_duration(self.wall_seconds)} | "
                         f"worker previewed {self.written_rows:,} rows (debug, nothing written)")
        else:
            lines.append(f"  took {_fmt_duration(self.wall_seconds)} | "
                         f"worker reported {self.written_rows:,} rows written")
        lines.append(f"  submitted {self.done_blocks:,} blocks  |  submission failed for {n_failed_blocks:,} blocks")
        lines.extend(self._mode_lines())
        if self.retry_rounds:
            lines.append(f"  {self.retry_rounds} automatic retry rounds ran, "
                         f"recovering {self.retry_recovered_blocks:,} blocks"
                         + (" (the ones below still failed afterwards)" if failed else ""))

        if failed:
            codes = {}
            for _lo, _hi, code, _m in failed:
                codes[code] = codes.get(code, 0) + 1
            lines.append("  failure causes: " + ", ".join(f"{c} x {n}" for c, n in codes.items()))
            lines.extend(meaning_lines(codes))
            lines.append("  failed height ranges:")
            for lo, hi, code, msg in failed[:MAX_FAIL_LINES]:
                span_txt = f"[{lo:,}, {hi:,}]" if hi > lo else f"[{lo:,}]"
                lines.append(f"    {span_txt}  {code}" + (f" -- {msg}" if msg else ""))
            if len(failed) > MAX_FAIL_LINES:
                lines.append(f"    ...and {len(failed) - MAX_FAIL_LINES} more ranges"
                             f" (full list in result.failed_ranges)")
            lines.append("  rerun the failed parts:")
            for lo, hi, _c, _m in failed[:MAX_FAIL_LINES]:
                lines.append(f"    pipe.backfill(start={lo}, end={hi}{self._mode_arg()})")
            if len(failed) > MAX_FAIL_LINES:
                lines.append(f"    ...(see result.failed_ranges for the rest)")
        if self._wrote():
            lines.append("  ⚠ \"submitted\" here means the task was dispatched and accepted by a worker, not that the data is in the table:")
            lines.append("    writing happens asynchronously in the background and becomes queryable a while after submission.")
            tbl = self.target_table or "the target table"
            lines.append(f"    For real progress, open {tbl}'s _write table in the frontend.")
        lines.append("=" * 56)
        return "\n".join(lines)

    def _mode_arg(self) -> str:
        """The mode as a pipe.backfill argument, so a rerun hint keeps the mode it came from."""
        return "" if self.mode == DIRECT else f', mode="{self.mode}"'

    def _wrote(self) -> bool:
        """Whether this run wrote anything (verify_only never does; if_changed only what differed
        and the block-by-block part; debug never does)."""
        if self.mode == VERIFY_ONLY or self.debug:
            return False
        if self.mode == IF_CHANGED:
            return bool(self.mismatched_ranges or self.tail_done or self.written_rows)
        return True

    def _mode_lines(self) -> list:
        """What a comparing mode found: counts, the differing ranges and the uncompared ones."""
        if self.mode == DIRECT:
            return []

        def span(lo, hi):
            return f"[{lo:,}, {hi:,}]" if hi > lo else f"[{lo:,}]"

        # Count only the bundles that came back with is_matched: under debug an older worker only
        # previews, and its successes say nothing about the table.
        not_compared = len(getattr(self.bundle_summary, "uncompared_bundles", None) or [])
        compared = (getattr(self.bundle_summary, "succeeded", 0) - not_compared
                    if self.bundle_summary else 0)
        differ = len(getattr(self.bundle_summary, "mismatched_bundles", None) or [])
        mismatched = self.mismatched_ranges
        uncompared = self.uncompared_ranges or []
        verify = self.mode == VERIFY_ONLY
        # a debug if_changed writes nothing, so what it finds is reported as what a real run does
        dry = verify or self.debug
        out = []
        if self.bundle_summary is None:
            out.append(f"  mode {self.mode}: no whole bundle in this range, so nothing was compared")
        elif dry:
            note = " (debug)" if self.debug else ""
            out.append(f"  mode {self.mode}{note}, nothing written: compared {compared:,} "
                       f"bundles, {compared - differ:,} match, {differ:,} differ")
        else:
            out.append(f"  mode if_changed: compared {compared:,} bundles, {compared - differ:,} "
                       f"unchanged (not written), {differ:,} differ (rewritten)")
        if not_compared:
            out.append(f"  {not_compared:,} bundles were not compared: the worker returned no "
                       f"comparison for them (under debug an older worker only previews)")
        if mismatched:
            if not dry:
                out.append("  rewritten height ranges:")
            elif verify:
                out.append("  differing height ranges:")
            else:
                out.append("  differing height ranges (a run without debug rewrites them):")
            out += [f"    {span(lo, hi)}" for lo, hi in mismatched[:MAX_FAIL_LINES]]
            if len(mismatched) > MAX_FAIL_LINES:
                out.append(f"    ...and {len(mismatched) - MAX_FAIL_LINES} more ranges"
                           f" (full list in result.mismatched_ranges)")
            if verify:
                out.append("  rewrite only these (with debug off):" if self.debug else
                           "  rewrite only these:")
                out += [f'    pipe.backfill(start={lo}, end={hi}, mode="{IF_CHANGED}")'
                        for lo, hi in mismatched[:MAX_FAIL_LINES]]
        if uncompared:
            if verify:
                out.append("  not compared and not run (block by block, which cannot compare and "
                           "would write):")
            elif self.debug:
                out.append("  not compared, only previewed (block by block, which cannot "
                           "compare):")
            else:
                out.append("  not compared, written directly (block by block, which cannot "
                           "compare):")
            out += [f"    {span(lo, hi)}" for lo, hi in uncompared]
        if not dry and (mismatched or uncompared):
            out.append("  tables downstream of this one need the ranges above recomputed")
        return out


class Pipeline:
    """One "source table -> function -> target table" derivation pipeline. See
    docs/pipeline-plan.md.

    Args:
        sources:  the source tables and what to run over their rows. Same shape as a call
                  config's: `{"table_id":..., "func_id":..., "args_tmpl":[ROW], "operator":...}`.
                  At least one.
        target:   target table name (or a table object with .name). Its kind decides the write
                  handler on its own (`_target_kind`): an L2 block table, a time table (whose
                  function returns `{id, time_at, value}` points) or a plain L1 table.
        requires: strictly required upstream tables: they trigger nothing and are not passed as
                  arguments, but the function looks rows up in them inside the worker, so heights
                  where they are not ready are never processed. In the realtime phase the
                  subscription's own alignment enforces this; in the backfill / fill-blocks phases
                  they count towards the height threshold together with the sources (see
                  `_upstream_names`).
        condition:    optional, only meaningful when writing a plain L1 table, forwarded to
                      NormalTableWriteHandler (a block table and a time table have no conditional
                      update, and ignore it).
        readiness:    `RowsReady` (the default, `from blockdb import RowsReady`) submits a block's
                      task as soon as upstream announces its rows as readable, instead of waiting
                      for it to be committed (a few hundred milliseconds earlier). `Committed`
                      waits for the commit; see "Readiness" below for when to pick it.

    **The same table may appear in both sources and requires** ("dual membership" below), e.g.
    when its new rows should trigger the function and the function also looks up its own already
    processed historical rows:

        Pipeline(
            sources=[{"table_id": "contract.contract_raw.eth", "func_id": ..., "args_tmpl": [ROW]},
                     {"table_id": "chain.event.eth", "func_id": ..., "args_tmpl": [ROW]}],
            requires=["contract.contract_raw.eth"],   # yes, the same table listed again
            target="...")

    The two places have different jobs and neither substitutes for the other: only as a source
    does its new block produce candidate heights, take part in deciding "is every source table
    complete at this height", and provide the emitted block; only as a required table is its
    `_height` consensus checked and that height required to be fully processed.

    **Readiness**
    Upstream announces a block twice: readable first, committed a few hundred milliseconds later.
    With `RowsReady` the task is submitted at whichever arrives first, so the pipeline starts that
    much sooner. `readiness=Committed` goes back to waiting for the committed announcement.

    What `RowsReady` does **not** relax is the dependency gate: `requires` tables are still held to
    their consensus height, which only the committed announcement moves (Subscribe's Check B). So a
    height is still only processed once every required table is committed at it, and reading
    those inside the function is as safe as it ever was.

    What it does widen is the window for a function reading a table it did **not** declare in
    `requires`. Such a function is racing upstream already; running a few hundred milliseconds
    earlier races a bit harder. The rule that makes this safe is the same one that was always
    there: **whatever the function reads belongs in `requires`.** Use `Committed` for a pipeline you
    are not sure about.

    Where the time actually comes from: a pipeline whose required tables are lagging gains nothing (Check B
    still holds the height back), and a table that is both a source and required gains nothing either
    (its own watermark still only moves on commit). The full gain lands on a single-trigger
    pipeline with no requires.
    """

    def __init__(self, sources=None, target=None, requires=None, condition=None,
                 readiness=None):
        """`sources` entries have the same shape as a call config's, so the two read alike:
        `{"table_id":..., "func_id":..., "args_tmpl":[ROW], "operator":...}`.

        `requires` names the tables that must have reached a height before it is processed. It
        takes a single table (or id) or a list, same as Subscribe's.

        `readiness` left as None means `RowsReady`; it is only resolved when subscribing, because
        blockdb-py (where the enum lives) is imported lazily.
        """
        if not sources:
            raise ValueError("Pipeline needs at least one source")
        if not target:
            raise ValueError("Pipeline needs a target table")
        self.sources = [dict(s) for s in sources]
        self.target = _table_name(target)
        if requires is None:
            requires = []
        elif isinstance(requires, str) or hasattr(requires, "name"):
            requires = [requires]
        self.requires = [_table_name(d) for d in requires]
        self.condition = condition
        if readiness is not None:
            from blockdb import Readiness  # lazy import
            if not isinstance(readiness, Readiness):
                raise TypeError(f"readiness must be Committed or RowsReady (from blockdb import ...), "
                                f"got {readiness!r}")
        self.readiness = readiness
        self._chain_id = None      # cache for _chain(): a pipeline's chain never changes midway
        self._lookback_refused = False   # the last subscription was refused for reaching back too far (see _replay_count)
        self._warned_low_target_start = False   # warn only once that the target's start is set too low

    # ---- internals ----
    def _trigger_sources(self) -> list:
        return [dict(s) for s in self.sources]

    def _source_names(self) -> list:
        return [_table_name(s.get("table_id")) for s in self.sources]

    def _upstream_names(self) -> list:
        """All upstream tables that **must be ready** = trigger sources + requires (deduplicated,
        order preserved).

        Required tables trigger nothing and are not passed as arguments, but the function looks rows up in
        them inside the worker -- running before they are ready means computing from empty/stale
        data and then marking that height as processed, the same class of error as backfilling
        across a hole in a source. So every "how far is upstream" decision (backfill's default end
        and range validation, update's fill target, the realtime lag check) takes the min over this
        set, not just over the trigger sources.
        The realtime phase additionally has Subscribe's alignment; the fill/backfill phases have
        no such guard and rely entirely on this.

        Deduplication: a dual-membership table (both trigger and requires, see the class docstring)
        appears once in each list, and without dedup the same table's consensus height would be
        queried twice -- the threshold is a min, so the second query changes nothing and only
        wastes an RPC.
        """
        names = []
        for n in self._source_names() + self.requires:
            if n not in names:
                names.append(n)
        return names

    def _ready_height(self) -> int:
        """The highest height every upstream (requires included) has reached contiguously."""
        return _source_latest_height(self._upstream_names())

    def _make_bundle_write_handler(self, kind, mode=DIRECT):
        """Write handler for the bundle stage (kind is looked up once by the caller and passed in
        so meta is not queried repeatedly, see `_target_kind`):
        block -> a `BlockTableWriteHandler` template (no block_bundle; backfill instantiates it per
        bundle with for_bundle(n); condition is meaningless for a block table and ignored);
        time  -> a `TimeTableWriteHandler` (condition is not part of that protocol and ignored);
        normal -> a `NormalTableWriteHandler` (condition forwarded)."""
        if kind == "block":
            return BlockTableWriteHandler(target=self.target, mode=mode)
        if kind == "time":
            return TimeTableWriteHandler(target=self.target)
        return NormalTableWriteHandler(target=self.target, condition=self.condition)

    # ---- verbs ----
    def backfill(self, start, end=None, *, mode=None, progress=None):
        """Bulk historical backfill of [start, end] (inclusive, block heights).

        - mode (block-table targets only): None / "direct" (default) writes as before;
          "if_changed" compares every whole bundle with the table and writes only the ones that
          differ; "verify_only" compares and writes nothing. The block-by-block part cannot be
          compared: if_changed must leave the table exactly as direct would, so it writes that
          part directly; verify_only must not write, so it does not run it. The result's
          `is_matched` / `mismatched_ranges` report what the comparison found.

        - end omitted -> read the strict source consensus (min across sources, see
          _source_latest_height).
        - **Exact to the height**: whole bundles run as bundle tasks (fast); the leftovers shorter
          than a bundle at the head/tail run as block tasks (slow but exact, never computing
          heights outside [start, end]). See _split_bundle_range.
        - **Concurrency / retries / timeout are not exposed**: internal defaults are used. timeout
          is always None = the worker default (i.e. the server maximum, 8h in the current
          deployment) and the Pipeline does not let users set it. TODO (a big change, see
          docs/pipeline-plan.md): make concurrency adaptive ("run more when slots are available,
          back off when they are not") instead of a fixed K.
        - **Failures are not retried midway; the whole run is swept RETRY_ROUNDS(=2) times
          afterwards**: failures during the run are just noted (the x line says they will be
          retried later), and once everything has run there is a RETRY_WAIT_S pause before they
          are rerun on their own, with the recovered count printed. Writes are idempotent, so
          anything that already succeeded is never rerun.
        - **Progress and summary are printed automatically**: a split plan line at the start, ETA
          during the run, and a whole-run summary at the end -- users need no `print(result)`.
        - **The range is validated before starting**: a end beyond the sources' contiguous
          (consensus) height raises ValueError and submits no task at all. Heights where upstream
          is not ready must not be backfilled, or the downstream table gets written empty and
          marked processed.
        - **Old blocks only run as whole bundles**: below the chain's online start height (about
          a week back) a start or end in the middle of a bundle is widened to that bundle's edge,
          and the widened range is printed. See _widen_to_bundles.
        - **The newest bundles run block by block**: a whole bundle ending within
          BUNDLE_HEAD_MARGIN blocks of where upstream is ready, or whose last block is younger
          than BUNDLE_HEAD_EXPORT_S, goes to the block stage. See _split_for_backfill.

        Returns a BackfillResult (the bundle stage's BackfillSummary + the head/tail block stage's
        statistics) for callers that want to inspect ok / written_rows programmatically.
        """
        if start < 0:
            raise ValueError(f"start({start}) must not be negative")
        mode = _normalize_mode(mode)
        origin = self._origin_height()   # start height: anything below it does not exist by definition
        # One consensus query per table, shared by the default end and the range validation
        # (**requires included**, see _upstream_names)
        heights = _upstream_heights(self._upstream_names())
        source_ready = min(heights.values()) if heights else 0
        if source_ready < origin:
            slow = ", ".join(n for n, h in heights.items() if h == source_ready)
            raise ValueError(
                f"upstream has nothing to backfill yet: {slow} has not processed a single block"
                f" (the start height is {origin:,}). Backfill once upstream has data.")
        if end is None:
            end = source_ready   # automatic mode: catch up to where every upstream is ready
        if end < origin:
            raise ValueError(
                f"the backfill range [{start:,}, {end:,}] lies entirely below the start "
                f"height {origin:,}. "
                f"Heights below the start height do not exist by definition (upstream has no data "
                f"and the target cannot be written), so there is nothing to fill. "
                f"Is end wrong?")
        if start < origin:
            # Heights below the start do not exist; passing 0 is a natural shortcut, so it is
            # simply clamped -- but say so, otherwise the "N blocks in total" in the summary will
            # not match expectations and look like a gap.
            print(f"[backfill] start={start:,} is below the start height {origin:,}, "
                  f"raised to {origin:,} (lower heights do not exist by definition, so there is "
                  f"nothing to fill)", flush=True)
            start = origin
        if end < start:
            raise ValueError(f"end({end}) < start({start})")

        # Before starting, check the range lies within upstream's **contiguous** data (the
        # consensus height, stopping at the first gap). Upstream is not actually ready above that:
        # the backend finds no data file for such a bundle and writes it as an **empty bundle**,
        # while leftover blocks are simply skipped because the scan returns nothing -- which means
        # those downstream heights get **written empty and marked as processed**, and cannot be
        # recovered once upstream data arrives. Worse, it reports "success, 0 rows", so a typo
        # (an extra digit, say) goes unnoticed. Better to raise before submitting a single task.
        if end > source_ready:
            slow = ", ".join(n for n, h in heights.items() if h == source_ready)
            raise ValueError(
                f"the backfill range goes beyond what upstream has ready: {slow} has contiguous "
                f"data only up to {source_ready:,}, while you asked to backfill up to "
                f"{end:,} ({end - source_ready:,} blocks more). "
                f"Upstream is not ready at those heights (not synced yet, or there is a gap), and "
                f"backfilling across them would write the downstream table empty and mark it "
                f"processed, beyond recovery. "
                f"Lower end to at most {source_ready:,}, or leave it out (to follow the "
                f"latest automatically)."
            )

        # Below the online start height only whole bundles can be computed, so a start or end in
        # the middle of a bundle down there is widened to the bundle's edge, and said so.
        online_start, online_table = _chain_online_start(self._chain())
        start, end = _widen_to_bundles(start, end, online_start, online_table, origin,
                                       source_ready, heights)

        # The target table must exist. _block_table_meta alone is not enough: it returns None both
        # for an L1 table and for "no such table", so a mistyped name would run as an L1 table and
        # then hit PLUGIN_FAILED on every block.
        _assert_table_exists(self.target, "target ")

        t_all = time.monotonic()
        trigger_sources = self._trigger_sources()
        kind = _target_kind(self.target)   # queried once, used by both stages
        if mode != DIRECT and kind != "block":
            raise ValueError(
                f"backfill(mode={mode!r}) only works on a block-table target, but {self.target} "
                f"is a {kind} table, whose writes cannot be compared. Leave mode out.")
        chain = self._chain()
        full_bundles, block_ranges = _split_for_backfill(
            start, end, source_ready, online_start, age_s=lambda h: _block_age_s(chain, h))

        n_batched = (full_bundles[1] - full_bundles[0] + 1) * BUNDLE_SIZE if full_bundles else 0
        n_tail = sum(hi - lo + 1 for lo, hi in block_ranges)
        if not n_batched:      # the whole range is under one batch -> everything block by block
            how = f"the whole {n_tail:,} blocks go one at a time (slow, less than one batch)"
        elif n_tail:
            how = f"{n_batched:,} blocks in bulk (fast), {n_tail:,} leftover blocks at the ends one at a time (slow)"
        else:
            how = f"all {n_batched:,} blocks in bulk (fast)"
        if full_bundles != _split_bundle_range(start, end)[0]:
            how += (f"; the newest whole bundles go one at a time too (ending within "
                    f"{BUNDLE_HEAD_MARGIN} blocks of where upstream is ready, or filled less than "
                    f"{BUNDLE_HEAD_EXPORT_S // 60} minutes ago, so their lake file may not be "
                    f"exported yet)")
        # config / handler shared by both stages (the final retries reuse them to rerun the failures)
        bundle_config = BundleCallConfigTemplate(sources=trigger_sources)
        bundle_handler = self._make_bundle_write_handler(kind, mode)
        make_handler = self._block_handler_factory(kind)
        # debug (BLOCKDB_DEBUG) writes nothing in either stage; the summary must not say otherwise
        debug = bool(getattr(bundle_handler, "debug", False))
        if debug:
            how += "; debug: nothing is written"
        if mode != DIRECT:
            how += (f"; mode {mode}: whole bundles are compared" if n_batched
                    else f"; mode {mode}: no whole bundle to compare")
            if n_tail and mode == VERIFY_ONLY:
                how += "; the blocks run one at a time cannot be compared and are not run"
            elif n_tail:
                how += ("; the blocks run one at a time cannot be compared and are only "
                        "previewed" if debug else
                        "; the blocks run one at a time cannot be compared and are written "
                        "directly")
        origin_note = f", start height {origin:,}" if origin else ""
        print(f"[backfill] {self.target} <- {', '.join(self._source_names())}"
              f" (upstream ready up to {source_ready:,}{origin_note}) | "
              f"heights [{start:,}, {end:,}], {end - start + 1:,} blocks: {how}",
              flush=True)

        # Whole-bundle stage: the existing bundle backfill (failures collected into the summary,
        # progress printed)
        # retry=0: no retries midway, failures are gathered and swept at the end (see RETRY_ROUNDS)
        bundle_summary = None
        if full_bundles is not None:
            fb, lb = full_bundles
            bundle_summary = backfill_block_bundles(
                fb, lb, bundle_config, bundle_handler,
                retry=0, retry_later=True,
                progress=progress,   # timeout not exposed: the worker default (server maximum, currently 8h)
            )

        # Head/tail leftovers: block tasks (read online by the worker), split by BATCH; no
        # fail-fast, failures are collected
        tail_done = 0
        tail_failures = []
        tail_written = 0
        failed_triples = {}   # height -> triple, kept for the final retries (rescanning is not worth it)
        bundle_only = {}      # height -> failure refused below the online start height: never retried
        missing = set()       # heights chain.block had no row for: no block id, so nothing to submit
        # verify_only must not write, and a block task cannot compare: its part is not run
        if block_ranges and mode != VERIFY_ONLY:
            total_tail = sum(hi - lo + 1 for lo, hi in block_ranges)
            t0 = time.monotonic()
            first_batch = bundle_summary is None   # no bundle stage before this -> this is the run's first batch
            for lo, hi in block_ranges:
                cursor = lo - 1
                while cursor < hi:
                    top = min(hi, cursor + BATCH)
                    triples, gap_end = _batch_or_gap(
                        chain, cursor + 1, top, CHAIN_BLOCK_WAIT_S if top == end else 0)
                    if not triples:
                        # Reported, not skipped: these heights would otherwise vanish from a run
                        # that reports everything as submitted.
                        for h in range(cursor + 1, gap_end + 1):
                            missing.add(h)
                            tail_failures.append((h, CHAIN_BLOCK_MISSING, _missing_msg(chain)))
                        cursor = gap_end
                        _print_tail_progress(tail_done + len(tail_failures), total_tail, t0)
                        continue
                    # timeout defaults to None = the server maximum; a failure of the very
                    # first block of the first batch aborts (the trial-run check)
                    d, f, w = run_blocks(triples, trigger_sources, make_handler,
                                         retry=0, fail_fast=False,
                                         abort_if_first_fails=first_batch)
                    first_batch = False
                    tail_done += d
                    tail_failures += f
                    tail_written += w
                    by_height = {t["height"]: t for t in triples}
                    for h, c, m in f:
                        if _is_bundle_only(m):
                            bundle_only[h] = (h, c, m)
                        else:
                            failed_triples[h] = by_height[h]
                    cursor = triples[-1]["height"]
                    _print_tail_progress(tail_done + len(tail_failures), total_tail, t0)

        # -- final retry sweep -- (see the RETRY_ROUNDS comment for why nothing is retried midway)
        retry_rounds = 0
        retry_recovered = 0
        for rnd in range(1, RETRY_ROUNDS + 1):
            bad_bundles = list(bundle_summary.failed_bundles) if bundle_summary else []
            if not bad_bundles and not failed_triples and not missing:
                break
            n_bad = len(bad_bundles) * BUNDLE_SIZE + len(failed_triples) + len(missing)
            print(f"[backfill] -- automatic retry, round {rnd}/{RETRY_ROUNDS} --", flush=True)
            print(f"[backfill] {n_bad:,} blocks did not go through; pausing {RETRY_WAIT_S}s before "
                  f"rerunning just those (anything that already succeeded is not rerun; repeated "
                  f"writes are idempotent anyway)", flush=True)
            time.sleep(RETRY_WAIT_S)
            retry_rounds = rnd
            if missing:
                # chain.block may have caught up in the meantime; whatever it now has is retried
                # like any other failed block
                found = _fetch_heights(chain, missing)
                failed_triples.update(found)
                missing -= set(found)
            bad_blocks = [failed_triples[h] for h in sorted(failed_triples)]
            if bad_bundles:
                # Rerun only the bundles that failed (not contiguous, hence run_bundle_ids rather
                # than the range version).
                sub = run_bundle_ids(
                    bad_bundles, bundle_config, bundle_handler,
                    retry=0, progress=progress, retry_later=(rnd < RETRY_ROUNDS))
                bundle_summary.merge_retry(sub)
            if bad_blocks:
                d, f, w = run_blocks(bad_blocks, trigger_sources, make_handler,
                                     retry=0, fail_fast=False)
                tail_done += d
                tail_written += w
                # the online start height may have moved past a block since the first try
                bundle_only.update({h: (h, c, m) for h, c, m in f if _is_bundle_only(m)})
                f = [x for x in f if x[0] not in bundle_only]
                still = {h for h, _c, _m in f}
                failed_triples = {h: t for h, t in failed_triples.items() if h in still}
            else:
                f = []
            tail_failures = (list(f) + [(h, CHAIN_BLOCK_MISSING, _missing_msg(chain))
                                        for h in sorted(missing)]
                             + [bundle_only[h] for h in sorted(bundle_only)])
            left = ((len(bundle_summary.failed_bundles) if bundle_summary else 0) * BUNDLE_SIZE
                    + len(failed_triples) + len(missing))
            retry_recovered += n_bad - left
            if left:
                tail = ", moving to the next round" if rnd < RETRY_ROUNDS else ", out of retries, see the summary below"
                print(f"[backfill] round {rnd}/{RETRY_ROUNDS} done: recovered {n_bad - left:,} blocks, "
                      f"{left:,} still not through{tail}", flush=True)
            else:
                print(f"[backfill] round {rnd}/{RETRY_ROUNDS} done: recovered {n_bad:,} blocks, "
                      f"everything filled ✓", flush=True)
                break

        if bundle_only:
            # Not retried above: the server refuses these blocks every time, so waiting out the
            # retry rounds would only delay the same answer. The range check at the top lets
            # them through only when the online start height moves past them during the run.
            calls = _backfill_calls([(h, h) for h in bundle_only], max(bundle_only) + 1)
            print(f"[backfill] {len(bundle_only):,} blocks were refused for being below the "
                  f"online start height and were not retried: by now they can only be computed "
                  f"a whole bundle at a time. Run: {'; '.join(calls)}", flush=True)

        result = BackfillResult(
            bundle_summary=bundle_summary, tail_done=tail_done,
            tail_failures=tail_failures, tail_written_rows=tail_written,
            start=start, end=end, target_table=self.target,
            retry_rounds=retry_rounds, retry_recovered_blocks=retry_recovered,
            wall_seconds=time.monotonic() - t_all,
            mode=mode, uncompared_ranges=list(block_ranges) if mode != DIRECT else [],
            debug=debug)
        print(result, flush=True)   # the summary prints itself; the return value is for programmatic callers
        return result

    def _chain(self):
        """Blocks come from the sources, so take the first source's chain (it decides which
        chain.block.<chain> is scanned).

        The result is cached on the instance: `_origin_height` needs it every time to build
        `chain.block.<chain>`, and a pipeline's chain never changes midway, so there is no point
        in repeating the meta RPC.
        """
        if self._chain_id is None:
            name = self._source_names()[0]
            meta = _block_table_meta(name)
            if not meta:
                raise RuntimeError(f"source {name} is not a block table, so it has no chain")
            self._chain_id = meta["chain_id"]
        return self._chain_id

    def _origin_height(self) -> int:
        """This pipeline's [lowest processable height] = the **max** of the start_heights involved.

        The max rather than just the target's, because anything below any participant's start
        cannot work and all three have to make way:
          - **target**: lower heights cannot be written, the server rejects them block by block
            (QueryRejected);
          - **each upstream (trigger + requires)**: upstream has no data at those heights by
            definition, so forcing it means computing from empty data and marking the height as
            processed -- the same class of error as backfilling across a hole in an upstream;
          - **`chain.block.<chain>`**: the per-block fill scans triples from it, and a scan below
            its start returns nothing, which `_catch_up` treats as "upstream is missing blocks"
            and raises, taking the whole pipeline down.

        Most tables are 0 today (in which case this returns 0 and behaves exactly as before), but
        not all, and there is no guarantee for the future.

        While taking the max, also warn about **a target whose start is set too low** (say the
        target is 0 while upstream is 25723889): that low stretch can never be filled, the target's
        `_height` starts at origin, and when the server computes consensus it compares that with
        the target's own start_height (`store/height.go`), finds a hole at the beginning and
        **decides the table has no consensus**. A downstream listing it in requires then waits
        forever. This is purely a configuration problem that the SDK can only report, not fix
        (changing start_height requires an empty table, and the proxy does not route that RPC
        today).
        """
        names = [self.target] + self._upstream_names()
        try:
            chain = self._chain()
        except RuntimeError:
            chain = None  # the source is not a block table (an L1 pipeline), which never scans per block anyway
        if chain is not None:
            names.append(_chain_block_table(chain))
        origin = max(_start_height(n) for n in names)

        if origin and not self._warned_low_target_start:
            target_start = _start_height(self.target)   # just queried above, served from cache
            # An L1 target has no `_height` and no notion of consensus, so no warning
            if origin > target_start and _block_table_meta(self.target) is not None:
                self._warned_low_target_start = True
                print(f"[pipeline] ⚠ the start height of {self.target} is {target_start:,}, "
                      f"but this pipeline can only process from {origin:,} (upstream starts "
                      f"higher). [{target_start:,}, {origin - 1:,}] will never hold data, and when "
                      f"the server computes consensus it will see a hole at the start of this "
                      f"table and decide it has no consensus -- a downstream listing it in "
                      f"requires would wait forever. The right fix is to set {self.target}'s "
                      f"start_height to {origin:,} as well (only possible while the table is "
                      f"still empty).", flush=True)
        return origin

    def _block_interval(self):
        """Seconds per block on this pipeline's chain, from the last INTERVAL_SAMPLE_BLOCKS
        heights of `chain.block.<chain>` (None when it cannot tell). The probe behind BlockPacer;
        it raises for a source that is not a block table, which the pacer treats as "unknown"
        and so stays at one block at a time.

        Sampled below the **highest** height `_height` records, not below the consensus height:
        a `chain.block` with an old hole has its consensus stuck at that hole (chain.block.monad:
        18,211,000 against a head past 107,000,000), and the block time back then says nothing
        about the chain today.

        Never waits out a rate limit: the realtime main thread re-probes from time to time, and a
        throttled probe just keeps the previous interval (BlockPacer swallows the error) instead
        of stalling realtime for minutes."""
        chain = self._chain()
        covered = _covered_intervals(_chain_block_table(chain, wait_out_throttle=False),
                                     wait_out_throttle=False)
        top = covered[-1][1] if covered else 0
        if top <= 0:
            return None
        return block_interval_from_triples(
            _fetch_block_triples(chain, max(0, top - INTERVAL_SAMPLE_BLOCKS), top,
                                 wait_out_throttle=False))

    def _make_pacer(self):
        """One BlockPacer per update run, shared by its fill-blocks and realtime phases."""
        pacer = BlockPacer(self._block_interval)
        pacer.refresh_interval()
        return pacer

    def _block_handler_factory(self, kind):
        """Return make_handler(block).

        No handler carries a block any more -- the writer reads it off the call config -- so the
        factory ignores its argument and every block reuses the same shape. It stays a factory
        because the call sites are written around one, and because `condition` still has to be
        forwarded for the L1 target only."""
        if kind == "block":
            return lambda blk: BlockTableWriteHandler(target=self.target)
        if kind == "time":
            return lambda blk: TimeTableWriteHandler(target=self.target)
        cond = self.condition
        return lambda blk: NormalTableWriteHandler(target=self.target, condition=cond)

    def _catch_up(self, chain, trigger_sources, make_handler, pacer=None):
        """Block backfill catch-up -- the [hole-driven] model (see docs/pipeline-plan.md §2/§3).

        Each round: read all of the target's `_height` intervals -> compute the holes **not yet
        covered** within [start height, source consensus] -> fill from the smallest hole onwards in
        BATCH steps, skipping covered ranges entirely. After `RESCAN_S` seconds it returns to the
        top of the loop and **rescans**, so whatever someone else (a backfill or another update)
        filled in the meantime is no longer a hole next round -- this is what lets backfill and
        update run at the same time without duplicating each other.

        Submission is **synchronous**: run_blocks returning means that batch really finished, and a
        failure raises -- but only after the same RETRY_BUDGET_S the realtime phase gets, because
        a restarted long-running update re-enters catch-up right behind the chain head, where a
        briefly-behind upstream is just as likely. The ranges filled during this round are additionally recorded in
        `self_done` and counted as covered: normally that matches the `_height` read back on the
        rescan (every processed block is registered), but if some block failed to register, going
        by `_height` alone would refill the same hole every round and spin in place -- recording it
        guarantees this round only moves forward.
        No holes left = caught up with upstream -> switch to realtime.

        Progress is printed automatically: the current height distribution first (holes to fill /
        source latest / amount pending), then a cursor + ETA line every PROGRESS_INTERVAL_S
        seconds, and one closing line once level.

        `pacer` (a BlockPacer) decides how many blocks run at once, from how old each batch is:
        within 24h max(3x the block rate, 2 blocks/s), older 2x the block rate. None keeps the old
        strictly serial behaviour.
        With a pacer, once the speed has been measured for BACKFILL_HINT_AFTER_S, a catch-up that
        would take longer than BACKFILL_HINT_S prints a one-off suggestion to run a bundle
        backfill -- and **carries on filling**: the user may or may not act on it, and either way
        the target must not be left with a hole.
        """
        t0 = time.monotonic()
        tick = _Ticker()
        header = False
        done = 0                                 # how many blocks this catch-up actually filled
        self_done = []                           # ranges filled during this round (anti-spin, see the docstring)
        origin = self._origin_height()           # start height: holes are only looked for above it (queried once, never changes)
        hinted = False                           # the backfill suggestion is printed once per run
        old_noticed = False                      # the holes below the online start are named once per run
        while True:
            latest = self._ready_height()   # how far upstream (requires included) got; it keeps rising, so reread every round
            # When latest < origin, `_missing_ranges` naturally returns nothing (the range is empty), no special case needed
            holes = _missing_ranges(_covered_intervals(self.target) + self_done,
                                    origin, latest)
            if not header:                       # only on the first round (holes already account for what others filled)
                _print_update_header(self.target, self._source_names(), holes, latest,
                                     requires=self.requires, origin=origin)
                header = True
            if latest < origin:
                # Upstream has not even processed the start block -> there is no height to fill,
                # so do not scan (an empty scan would be treated as "upstream is missing blocks"
                # and raise). The header has already been printed, so add the real reason --
                # otherwise the user reads "no holes" as "already caught up".
                print(f"[update][fill] (more precisely: upstream has not reached the start height "
                      f"{origin:,} yet, only {latest:,}, and no height exists in between)", flush=True)
                return
            old = []
            if holes:
                # Asked every round: it moves forward while a long catch-up runs. Holes below it
                # are left to a bundle backfill, so they are named and skipped; the rest still
                # runs, and the user can backfill the old part at the same time.
                online_start, online_table = _chain_online_start(chain)
                old, holes = _split_at_online_start(holes, online_start)
                if old and not old_noticed:
                    old_noticed = True
                    _print_bundle_only_holes("[update][fill]", self.target, old, online_start,
                                             online_table)
            if not holes:                        # no holes = caught up with upstream -> catch-up ends
                left = " apart from the blocks below the online start height above" if old else ""
                print(f"[update][fill] caught up with the source (height {latest:,}, judged by what "
                      f"`_height` actually records, not by a local cursor){left} -> switching to "
                      f"[realtime]", flush=True)
                return
            todo = sum(hi - lo + 1 for lo, hi in holes)
            round_done = 0                       # filled during this round, against `todo`
            deadline = time.monotonic() + RESCAN_S
            for lo, hi in holes:
                cursor = lo - 1                  # holes are inclusive, so start filling at lo
                while cursor < hi:
                    top = min(hi, cursor + BATCH)
                    triples = _contiguous_triples(chain, cursor + 1, top)
                    if not triples:
                        # chain.block should have no holes: empty = a broken scan or missing upstream blocks, do not stop silently
                        raise RuntimeError(
                            f"catch-up: {_chain_block_label(chain)} has no block at {cursor + 1} after "
                            f"waiting {CHAIN_BLOCK_WAIT_S}s (source latest={latest}); a broken scan "
                            f"or missing upstream blocks")
                    top = triples[-1]["height"]   # only what chain.block already shows; the rest next batch
                    # budget_s: the same retry budget the realtime phase gets. Catch-up is not
                    # the "old heights, upstream long settled" phase it looks like -- a
                    # long-running update that restarts re-enters it right behind the chain
                    # head, so it meets exactly the same briefly-behind upstream. Only the first
                    # failing block spends the budget, since fail_fast stops the batch there.
                    if pacer is not None:
                        pacer.refresh_interval()     # cheap: only re-probes every INTERVAL_REFRESH_S
                        pacer.set_age(_triple_age_s(triples[0]))   # recent (<24h) blocks go faster
                    run_blocks(triples, trigger_sources, make_handler,
                               budget_s=RETRY_BUDGET_S,  # synchronous; a failure raises and stops
                               pacer=pacer)
                    done += top - cursor
                    round_done += top - cursor
                    if not hinted and pacer is not None:
                        hinted = self._maybe_hint_backfill(
                            pacer, done, t0, todo - round_done, top + 1, holes[-1][1])
                    if self_done and self_done[-1][1] >= cursor:   # merge with the previous range when they touch
                        self_done[-1] = (self_done[-1][0], top)
                    else:
                        self_done.append((cursor + 1, top))
                    cursor = top
                    if tick.due():
                        _print_catch_up_progress(cursor, done, todo, t0,
                                                 pace=pacer.describe() if pacer else None)
                    if time.monotonic() >= deadline:
                        break                    # time is up -> back to the top and rescan (someone may have filled a lot)
                if time.monotonic() >= deadline:
                    break

    @staticmethod
    def _maybe_hint_backfill(pacer, done, t0, remaining, lo, hi):
        """Print the bundle-backfill suggestion if catching up looks too slow; True once printed.

        Judged on the **measured** speed (blocks filled so far / time spent), and only after
        BACKFILL_HINT_AFTER_S so the first few blocks do not decide it. Without a block interval
        there is nothing to compare against, so nothing is said.
        """
        elapsed = time.monotonic() - t0
        if remaining <= 0 or not pacer.interval_s or elapsed < BACKFILL_HINT_AFTER_S or done <= 0:
            return False
        speed = done / elapsed
        net = speed - 1 / pacer.interval_s
        if net > 0 and remaining / net <= BACKFILL_HINT_S:
            return False
        _print_backfill_hint(remaining, speed, pacer.interval_s, lo, hi)
        return True

    def _blocks(self, sub):
        """The aligned block stream.

        Alignment, per-height deduplication and the early-read asymmetry all live inside
        `Subscribe` now, so there is nothing left to do here: a height arrives once, only after
        every source has it and every `requires` is caught up at it.
        """
        return sub.listen()

    def _deferred_triples(self, deferred, n, origin):
        """Resolve up to `n` deferred heights (lowest first) into triples from `chain.block`.
        Heights `chain.block` does not show yet, or a failed read, go back to `deferred`."""
        heights = [h for h in deferred.take(max(1, n), REALTIME_DEFER_SPAN)
                   if not origin or h >= origin]
        if not heights:
            return []
        try:
            got = {t["height"]: t for t in _fetch_block_triples(
                self._chain(), heights[0], heights[-1], wait_out_throttle=False)}
        except Exception as e:  # noqa: BLE001 -- keep them, try again on the next turn
            print(f"[update][realtime] could not read chain.block for {len(heights):,} deferred "
                  f"heights from {heights[0]:,} ({type(e).__name__}: {e}); retrying", flush=True)
            deferred.put_back(heights)
            return []
        deferred.put_back([h for h in heights if h not in got])
        return [got[h] for h in heights if h in got]

    def _warn_if_upstream_diverges(self, pacer):
        """Say at startup when the upstream tables are far apart (more than UPSTREAM_DIVERGE_S of
        blocks): a height is processed only once every source has it, so the pipeline will
        process nothing above the lagging one -- better known now than from a warning hours in.
        Only says; a failed look says nothing."""
        interval = getattr(pacer, "interval_s", None)
        if len(self._upstream_names()) < 2 or not interval:
            return
        try:
            heights = _upstream_positions(self._source_names(), self.requires)
        except Exception:  # noqa: BLE001 -- a startup hint must not stop the pipeline
            return
        top = max(heights.values())
        lag_name, lag_height = min(heights.items(), key=lambda kv: kv[1])
        gap = top - lag_height
        if gap * interval <= UPSTREAM_DIVERGE_S:
            return
        parts = ", ".join(f"{n}={h:,}" for n, h in heights.items())
        print(f"[update] ⚠ {lag_name} is {gap:,} blocks (~{_fmt_duration(gap * interval)}) behind "
              f"the other upstream tables ({parts}). A height is processed only once every source "
              f"has it, so this pipeline processes nothing above {lag_height:,} until it catches "
              f"up. Backfill {lag_name} first.", file=sys.stderr, flush=True)

    def _idle_status(self, idle_s):
        """Print a "who are we waiting on" line when the realtime phase has had nothing to process
        for a while. **It only logs, it takes no action.**

        Having nothing to process is a **normal state**: either upstream has not moved, or those
        upstream heights were written as bundles (bundle writes deliberately emit no subscription
        events, only fresh blocks do), so the realtime phase is supposed to keep waiting for the
        next real event.
        Heights left behind in between are filled by the hole repair on its own thread, not by
        this loop (see update's docstring).

        Without this line a quiet realtime phase looks exactly like a hang; it lays out how far each
        upstream and the target got, so it is obvious at a glance who is not moving.
        """
        try:
            # wait_out_throttle=False: a status line is worth a few seconds, not the minutes a
            # rate window can take. Being rate-limited simply skips one line (the realtime loop
            # goes on submitting either way) instead of stalling the loop that prints it.
            heights = _upstream_heights(self._upstream_names(), wait_out_throttle=False)
        except Exception as e:   # noqa: BLE001 -- a failing log must not take the pipeline down
            print(f"[update][realtime] the idle self-check failed ({type(e).__name__}: {e}), still waiting for new blocks",
                  flush=True)
            return
        parts = ", ".join(f"{n}={h:,}" for n, h in heights.items())
        mins = max(1, int(idle_s // 60))
        print(f"[update][realtime] no new block to process in the last {mins} minutes (normal, "
              f"waiting for the next subscription event). Upstream consensus heights: {parts}", flush=True)

    def _subscribe_and_process(self, make_handler, lookback, *, max_blocks=None, origin=0,
                               pacer=None, repair=None, deferred=None, backlog_watch=None):
        """Open the subscription (replaying `lookback` blocks first) and submit one block task per
        block that arrives.

        Blocks below `origin` (the start height) are dropped: those heights do not exist by
        definition and every submission would be rejected by the server (QueryRejected). Normally
        the realtime phase only sees the newest blocks, far above the start, so this never fires;
        but if the target's start_height sits **before** a point upstream has not passed yet (a
        fresh table whose start was just configured while upstream is still catching up), the
        realtime phase would keep submitting doomed tasks and do nothing but fill the error log.

        **Once realtime, always realtime**: a broken subscription stream is reconnected by
        blockdb's `Subscribe` itself, and with no blocks it simply waits. **It never falls back to
        the fill-blocks phase because it is behind.** Holes left behind are filled slowly on the
        side by `repair` (a _HoleRepair running on its own thread; None = none, as for an L1
        target). All this loop does for it is publish `repair.frontier`, the lowest height
        realtime has not finished, so repair never touches a height realtime is still working on
        -- or None while this subscription has handed over nothing, rather than the previous
        subscription's: a fresh one waiting on a lagging `requires` table can deliver nothing for
        an hour, and a stale frontier would keep repair off a hole it could already fill.

        True is returned in exactly one case: max_blocks was reached (used by tests). False means
        the subscription side ended for good (closed, or the reader thread raised), so the caller
        should resubscribe.

        Why a thread reads the blocks: with the main thread doing `for block in stream` directly,
        no blocks means blocking forever with not a single status line, indistinguishable from a
        hang. Instead a background thread pushes into a queue and the main thread polls it,
        printing a "who are we waiting on" line after every IDLE_CHECK_S without a block (see
        _idle_status).

        **How many blocks run at once** is `pacer`'s call (a BlockPacer; None = one at a time), at
        the recent speed: max(3x the block rate, 2 blocks/s). The main thread hands a block to the event loop only while
        fewer than the pacer's limit are running, so there are never more than a handful of block
        coroutines alive; the tasks may finish out of order, which `_height` does not mind.

        **Backlog**: an upstream writing a range block by block can emit events far faster than
        the chain produces blocks. Beyond REALTIME_BACKLOG_MAX queued events the subscription
        thread keeps only the height (`deferred`, a _Deferred owned by the caller so it survives
        resubscribes); the main thread resolves those from `chain.block`, lowest first, whenever
        the queue is empty. Realtime always runs at the recent speed (BlockPacer: max(3x the
        block rate, 2 blocks/s)), backlog or not. A block that still fails
        after RETRY_BUDGET_S raises BlockBackfillError exactly as before (the caller dies and the
        restart's catch-up fills that height); the others still running are cancelled with it.

        **A replaced block gives way**: once the subscription announces a height again with
        another block (`_Announcements`), the older block is not retried and its failure does not
        raise; the newer block's failure still does (see REPLACED in _block_backfill).
        """
        from blockdb import Subscribe  # lazy import
        try:
            from blockdb import Committed, RowsReady
        except ImportError:
            raise RuntimeError(
                "Pipeline needs a blockdb-py whose Subscribe takes readiness=Committed/RowsReady. "
                "The installed one is older (early_read=...). Upgrade blockdb-py.") from None

        readiness = RowsReady if self.readiness is None else self.readiness
        sources = self._source_names()
        watched = self._upstream_names()   # sources + requires, deduplicated (a dual-membership table is subscribed once)
        lookback = self._replay_count(lookback)
        print(f"[update][realtime] subscribing to {', '.join(watched)}"
              f" (replaying the last {lookback} blocks first, an overlap window as an idempotency "
              f"safety net){', early read on' if readiness is not Committed else ''}, processing block by "
              f"block... (a status line explaining who we are waiting on appears after "
              f"{int(IDLE_CHECK_S // 60)} minutes without a block)",
              flush=True)
        sub = _subscribe(Subscribe, sources, self.requires, lookback, readiness)
        if not hasattr(sub, "close"):
            # Older blockdb-py Subscribe: it returns as soon as the stream breaks (no reconnect)
            # and cannot be stopped from another thread. The realtime phase would then exit along
            # with upstream, very silently -- better to report clearly before starting.
            raise RuntimeError(
                "Pipeline.update needs a blockdb-py with automatic reconnection (Subscribe must "
                "have close()). The installed version is older: a broken subscription stream is "
                "treated as completion and the whole realtime pipeline exits without recovering. "
                "Please upgrade blockdb-py and rerun.")
        trigger_sources = self._trigger_sources()
        if pacer is None:
            pacer = BlockPacer(None)   # no block interval -> one block at a time
        engine = _LoopThread.get()
        gate = SlotGate()
        running = {}                  # concurrent future -> height, the realtime block tasks handed to the loop
        last_height = None            # the last realtime height handed over from the queue
        if deferred is None:
            deferred = _Deferred()
        announcements = _Announcements()
        # Heights whose older block gave way while the newer one is still queued: realtime has not
        # finished them, but nothing in `running` says so. Without this the frontier handed to
        # repair passes them and repair may run the height too.
        given_way = set()
        pacer.set_age(0)   # realtime is always recent (Subscribe replays an hour at most)
        # Unbounded on purpose: with a bounded queue, a pump thread stuck in put() could not be
        # shut down when the main thread leaves. It does not grow past REALTIME_BACKLOG_MAX
        # anyway: beyond that the pump keeps only heights (see _Deferred).
        inbox = queue.Queue()
        pump_error = []

        def _pump():
            """Background thread: push aligned blocks into the queue. The generator runs only in
            this thread."""
            try:
                for blk in self._blocks(sub):
                    # announced on arrival, not when handed over: a replacement waiting in the
                    # queue behind the block it replaces is what has to stop that block
                    seq = announcements.announce(blk.block_height)
                    if inbox.qsize() >= REALTIME_BACKLOG_MAX:
                        deferred.add(blk.block_height)
                    else:
                        inbox.put((blk, seq))
            except BaseException as e:   # noqa: BLE001 -- report it on the main thread, do not die in here
                pump_error.append(e)
            finally:
                inbox.put(_STREAM_END)

        pump = threading.Thread(target=_pump, name="blockx-subscribe", daemon=True)
        pump.start()

        def _reap(wait=False):
            """Collect finished block tasks; a height that still failed after its retry budget
            raises, as the synchronous path used to. `wait` = first wait for all of them."""
            if wait and running:
                concurrent.futures.wait(list(running))
            for fut in [f for f in running if f.done()]:
                running.pop(fut)
                height, ok, code, msg, _written = fut.result()
                if code == REPLACED:   # its height is the newer task's
                    if repair is not None:   # only the frontier needs to know
                        given_way.add(height)
                elif not ok:
                    raise BlockBackfillError(height, code, msg)

        n = 0
        skipped = 0          # blocks dropped for being below the start height
        tick = _Ticker()
        last_block = time.monotonic()    # for the idle self-check

        def _submit(triple, seq):
            """Hand one block to the event loop; True once max_blocks (tests) is reached.
            `seq` is the block's announcement (see _Announcements)."""
            nonlocal n
            pacer.refresh_interval()   # cheap: only re-probes every INTERVAL_REFRESH_S
            height = triple["height"]
            announcements.handed_over(height, seq)
            running[engine.spawn(_run_one_block_async(
                triple, trigger_sources, make_handler, DEFAULT_BLOCK_RETRY, None, gate,
                RETRY_BUDGET_S, pacer,
                replaced=lambda: announcements.replaced(height, seq)))] = height
            n += 1
            if tick.due():
                backlog = inbox.qsize() + len(deferred)
                more = (f"; backlog {inbox.qsize():,} queued + {len(deferred):,} deferred"
                        if backlog else "")
                print(f"[update][realtime] submitted up to height {triple['height']:,}"
                      f" ({n:,} blocks in this realtime run; {pacer.describe()}{more})", flush=True)
            return max_blocks is not None and n >= max_blocks

        try:
            while True:
                _reap()
                if backlog_watch is not None:
                    backlog_watch.check(sub)     # self-throttled; warns about a source far behind
                if repair is not None:
                    # the lowest height realtime has not finished: in flight, given way to a block
                    # still queued, deferred, or the next it gets from the queue
                    given_way.difference_update([h for h in given_way
                                                 if not announcements.waiting(h)])
                    unfinished = list(running.values()) + list(given_way)
                    low = deferred.lowest()
                    if low is not None:
                        unfinished.append(low)
                    if last_height is not None:
                        unfinished.append(last_height + 1)
                    repair.frontier = min(unfinished) if unfinished else None
                if len(running) >= pacer.limit:
                    # every place is taken: wait for one to free up instead of queueing more
                    # coroutines behind the pacer (that is what burned a core on hood)
                    concurrent.futures.wait(list(running), timeout=REALTIME_POLL_S,
                                            return_when=concurrent.futures.FIRST_COMPLETED)
                    continue
                try:
                    block = inbox.get_nowait()
                except queue.Empty:
                    block = None
                if block is None and len(deferred):
                    triples = self._deferred_triples(deferred, pacer.limit - len(running), origin)
                    if triples:
                        last_block = time.monotonic()
                        for triple in triples:
                            # read back from chain.block, not taken from an event: it counts as its
                            # height's newest announcement so far, replaced only by a later one
                            seq = announcements.latest(triple["height"])
                            if seq is None:
                                seq = announcements.announce(triple["height"])
                            if _submit(triple, seq):
                                _reap(wait=True)
                                return True
                        continue
                    # nothing resolvable right now (chain.block not showing them yet, or the read
                    # failed): wait on the queue below rather than spin on chain.block
                if block is None:
                    try:
                        block = inbox.get(timeout=REALTIME_POLL_S)
                    except queue.Empty:
                        idle = time.monotonic() - last_block
                        if idle >= IDLE_CHECK_S and not running and not len(deferred):
                            # while a source is far behind, its warning says why nothing comes;
                            # "normal, waiting" would contradict it
                            if backlog_watch is None or not backlog_watch.lagging:
                                self._idle_status(idle)   # prints one status line, takes no action
                            last_block = time.monotonic()
                        continue
                last_block = time.monotonic()
                if block is _STREAM_END:
                    _reap(wait=True)   # let what was already handed over finish (or raise) first
                    # Subscribe reconnects on its own, so only two things reach here: the
                    # aligning/processing thread raised, or the subscription was closed. Neither
                    # should take the whole pipeline down; leave resubscribing to the caller.
                    if pump_error:
                        err = pump_error[0]
                        self._lookback_refused = "subscribe.max_lookback" in str(err)
                        if self._lookback_refused:
                            # Expected on a slow chain (see _replay_count) rather than a fault, so
                            # one line instead of an error with a stack
                            print(f"[update][realtime] the server will not replay {lookback} blocks "
                                  f"on this chain: they reach back further than the "
                                  f"{SUBSCRIBE_MAX_LOOKBACK_S // 60} minutes a subscription replays "
                                  f"at most -> resubscribing in {REALTIME_RESTART_WAIT_S}s with the "
                                  f"blocks inside that window", flush=True)
                        else:
                            print(f"[update][realtime] subscription error: {type(err).__name__}: "
                                  f"{err} -> resubscribing in {REALTIME_RESTART_WAIT_S}s", flush=True)
                            # The thread's stack is lost unless printed, and troubleshooting depends on it
                            traceback.print_exception(type(err), err, err.__traceback__)
                    else:
                        print("[update][realtime] subscription ended -> resubscribing", flush=True)
                    time.sleep(REALTIME_RESTART_WAIT_S)   # do not spin and burn CPU
                    return False
                block, seq = block   # the pump queues (event, its announcement)
                # The subscription yields WorldStateReadyEvent, whose fields are named after the
                # columns a block table's rows carry (block_id / block_height / block_timestamp).
                # Reading the old id / height off it would not raise -- it would submit tasks with
                # an empty block id and a height of 0, so every block would fail the `origin`
                # check below and the realtime phase would quietly submit nothing.
                triple = {
                    "id": block.block_id,
                    "height": block.block_height,
                    "timestamp": block.block_timestamp,
                }
                if origin and triple["height"] < origin:
                    skipped += 1
                    if tick.due():
                        print(f"[update][realtime] skipping height {triple['height']:,} (below the "
                              f"start height {origin:,}, such heights do not exist by definition); "
                              f"{skipped:,} blocks skipped so far",
                              flush=True)
                    continue
                last_height = triple["height"]
                if _submit(triple, seq):
                    _reap(wait=True)
                    return True
        finally:
            for fut in running:   # only non-empty when leaving on an error: nothing is left half-owned
                fut.cancel()
            # Closing the subscription goes through sub.close() (cancelling the gRPC stream across
            # threads); the generator must not be closed, because it is running in the pump thread
            # and closing it from the main thread hits "generator already executing".
            sub.close()
            pump.join(timeout=PUMP_JOIN_S)

    def _replay_count(self, lookback):
        """`lookback`, unless the last subscription was refused for reaching back further than
        Subscribe replays: then trimmed to what it will replay on this pipeline's chain (see
        _fit_lookback), saying so. Unchanged without block sources.

        Only after a refusal, and for the next subscription only: the server places the window
        against its own newest block and clock, so any count worked out here can cut a block it
        would have replayed. Every later resubscribe asks for the full lookback again.

        The heights cut off are not handed to a target's `_DroppedRepair`: they are older than
        the replay, and on a plain table keyed without a `condition` writing an old block after a
        newer one rolls the row back. Untrimmed, the server would refuse the subscription until
        the window slid past them anyway."""
        if not self._lookback_refused:
            return lookback
        self._lookback_refused = False
        try:
            chain = self._chain()
        except RuntimeError:
            return lookback
        fit = _fit_lookback(chain, lookback)
        if fit < lookback:
            print(f"[update][realtime] replaying {fit} blocks instead of {lookback}: on {chain} "
                  f"{lookback} blocks reach back further than the "
                  f"{SUBSCRIBE_MAX_LOOKBACK_S // 60} minutes a subscription replays at most "
                  f"(on a block target the hole repair fills any height this leaves out)",
                  flush=True)
        return fit

    def update(self, lookback=DEFAULT_LOOKBACK):
        """Realtime plus a one-off block catch-up before it starts (see docs/pipeline-plan.md §3).
        **Long-running; it never exits on its own.**

        Two phases, **one-way**:
        1. [fill blocks] runs only at startup, bringing the target up to the upstream consensus
           (block by block, with block tasks; faster than the chain produces blocks, see
           BlockPacer -- and if that still looks slow it suggests a bundle backfill while carrying
           on);
        2. [realtime] switches to Subscribe once level and **stays realtime, never returning to
           filling**. A broken stream is reconnected; with no blocks it waits; each event that
           passes alignment processes one height, **even when it jumps far above the previous one**
           (the gap in between was written upstream as bundles, or upstream paused -- bundle writes
           deliberately emit no subscription events).

        **Heights left behind** (a dropped subscription event, an upstream that filled a range
        late, a restart) are picked up on the side of realtime by a slow hole repair
        (`_HoleRepair`, on its own thread): every REPAIR_SCAN_S it rescans `_height` and fills
        every hole lowest first at the same speed rule as filling blocks, and asks for a `pipe.backfill(...)`
        for holes that would take long at that pace. Realtime itself never stops to fill:
        crawling block by block while new events pile up would only open new holes.

        `lookback` is how many blocks to replay before tailing live -- an overlap window that
        makes a restart idempotent rather than a way to catch up (writes are idempotent, so
        re-processing the overlap is free). It is a **block count**, resolved by the server against
        each table's own chain.

        - L1 or time-table target: no height progress, so filling is skipped and realtime starts
          immediately.
        - **A source far behind the others** (still backfilling): a height is processed only once
          every source has it, so nothing above the lagging one is processed until it catches up.
          Said at startup, and on stderr every 10 minutes while the subscription drops the heights
          it can no longer hold (holding them all would run the process out of memory).
          The dropped heights are filled once the source catches up: by the hole repair for a block
          target, from the dropped ranges (in memory) for an L1/time target. See _BacklogWatch.

        Status is printed throughout: filling or realtime, which height was processed, and who we
        are waiting on while idle. Users need no print of their own.
        """
        kind = _target_kind(self.target)
        make_handler = self._block_handler_factory(kind)

        if kind != "block":
            what = "a time table" if kind == "time" else "a plain L1 table"
            print("=" * 56, flush=True)
            print(f"[update] target = {self.target} ({what}, no block height progress)", flush=True)
            print(f"[update] source = {', '.join(self._source_names())}", flush=True)
            print("[update] no height to resume from -> skipping [fill blocks], going straight to [realtime]", flush=True)
            _print_submit_caveat(self.target)
            print("=" * 56, flush=True)
            pacer = self._make_pacer()
            self._warn_if_upstream_diverges(pacer)
            deferred = _Deferred()     # kept across resubscribes
            # No `_height` to find holes in, so only what the subscription drops (a source far
            # behind, a skipped height) is filled, from the ranges it hands over -- and only with
            # block sources: without heights nothing can be dropped or filled by height.
            repair = None
            try:
                chain = self._chain()
            except RuntimeError:
                chain = None
            if chain is not None:
                repair = _DroppedRepair(self.target, chain, self._origin_height(),
                                        self._upstream_names(), lookback=lookback)
                repair.start(pacer, self._trigger_sources(), make_handler)
            watch = _BacklogWatch(self.target, self._source_names(), self.requires, repair,
                                  has_height=False)
            try:
                while True:   # L1: a long-running subscription; resubscribe when the subscription side ends for good
                    if self._subscribe_and_process(make_handler, lookback, pacer=pacer,
                                                   repair=repair, deferred=deferred,
                                                   backlog_watch=watch):
                        return   # only max_blocks (tests) reaches this
                    print("[update] resubscribing...", flush=True)
            finally:
                if repair is not None:
                    repair.stop()

        chain = self._chain()
        trigger_sources = self._trigger_sources()
        origin = self._origin_height()   # shared by the fill and realtime phases (`_start_height` is cached, so no extra RPCs)
        pacer = self._make_pacer()       # one for both phases: the block interval and task latency carry over
        self._warn_if_upstream_diverges(pacer)
        self._catch_up(chain, trigger_sources, make_handler, pacer)   # filled once, at startup only
        repair = _HoleRepair(self.target, chain, origin, self._upstream_names(),
                             lookback=lookback)   # kept across resubscribes
        repair.start(pacer, trigger_sources, make_handler)
        deferred = _Deferred()           # kept across resubscribes: nothing queued is lost
        watch = _BacklogWatch(self.target, self._source_names(), self.requires)   # dropped heights: found by repair in `_height`
        try:
            while True:   # realtime forever after: resubscribe when the subscription side ends for good, never going back to filling
                if self._subscribe_and_process(make_handler, lookback, origin=origin, pacer=pacer,
                                               repair=repair, deferred=deferred,
                                               backlog_watch=watch):
                    return   # only max_blocks (tests) reaches this; in production realtime never "ends normally"
                print("[update] resubscribing...", flush=True)
        finally:
            repair.stop()
