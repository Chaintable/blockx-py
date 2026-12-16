"""What a task failure code means, in words a user can act on.

A failed block or bundle comes back from the worker as a bare code (`TIMED_OUT`,
`BUNDLE_HASH_MISMATCH`, ...) plus the server's message. The code alone does not say whether the
fault is in the user's function, in the source data, or in the cluster, nor whether rerunning will
help -- so wherever a code is shown to the user, `meaning(code)` is shown with it. Unknown codes get
nothing added; the code and message are always kept as they were.

Sources: blockx internal/plugin/callbuilder/types/errors.go (BUILDER_* / BUNDLE_HASH_* / TIMED_OUT
/ CANCELLED), internal/worker/adapters/orchestrator_phases.go (PLUGIN_FAILED ...),
internal/worker/core/types.go (WORKER_SHUTDOWN), the CALL_FAILED of the dispatcher and the
comparison messages of internal/plugin/event/blocktablewrite/bundle (PLUGIN_FAILED).
"""

import re

_RERUN = "Rerun these heights."
_REPORT = "Report the source table and bundle number to whoever maintains that table."

_MEANINGS = {
    "CALL_FAILED":
        "your function raised an exception on this data (the message is that exception). Fix the "
        "function, or handle the data it fails on, then rerun these heights.",
    "PLUGIN_FAILED":
        "writing your function's output to the target table failed -- usually the rows do not fit "
        "the target table (missing or mistyped columns), or the table does not exist. See the "
        "message for details.",
    "TIMED_OUT":
        "it did not finish within the task time limit. When the cluster was busy a rerun usually "
        "succeeds; if the same heights keep timing out, the function is too slow on them.",
    "WORKER_SHUTDOWN":
        "the worker running it restarted; this is not caused by your code. " + _RERUN,
    "CANCELLED":
        "the task was cancelled before it finished. " + _RERUN,
    "BUNDLE_HASH_MISMATCH":
        "the source table's exported copy of this bundle is missing or does not match BlockDB. "
        "Usually the export has not caught up yet (it can lag an hour or more), so rerun later; "
        "if it persists, " + _REPORT[0].lower() + _REPORT[1:],
    "BUNDLE_HASH_NOT_READY":
        "the source table has not finished this bundle yet. Rerun later.",
    "BUNDLE_HASH_INVALID":
        "the source table's record of this bundle is malformed, so a rerun will not help. " + _REPORT,
    "BUILDER_IO_FAILED":
        "reading this bundle's source data failed. Rerun; if the same bundle keeps failing, its "
        "data file may be missing upstream -- " + _REPORT[0].lower() + _REPORT[1:],
    "BUILDER_DATA_INVALID":
        "this bundle's source data could not be read as expected, so a rerun will not help. "
        + _REPORT,
    "CHAIN_BLOCK_MISSING":
        "chain.block has no row for these heights, so there is no block id to submit them with "
        "(nothing was run). Usually chain.block has a hole there or has not caught up yet; rerun "
        "these heights once it has them.",
    "WRITE_MODE_UNSUPPORTED":
        "the worker does not support write modes yet: it ignored mode and wrote the bundle as a "
        "direct write, so nothing was compared. Use the default mode until the bundle cluster "
        "supports write modes.",
    "BUILDER_INVALID_CONFIG":
        "the sources were rejected as configured; check each source's table_id, func_id and "
        "args.",
}


# CALL_FAILED covers every exception raised while the function ran, including the ones raised by
# a node RPC the function made. Those are not bugs in the function, and telling the user to "fix the
# function" sends them the wrong way, so the message is checked for them first.
_NODE_UNAVAILABLE = re.compile(
    r"noderpc: http status 5\d\d|gateway timeout|bad gateway|service unavailable", re.IGNORECASE)
_BLOCK_NOT_CANONICAL = re.compile(r"-39007|block 0x[0-9a-f]+ is invalid", re.IGNORECASE)

_CALL_FAILED_BY_MESSAGE = (
    (_BLOCK_NOT_CANONICAL,
     "the chain node rejected this block as not on the canonical chain: the source table still "
     "holds a block at this height that was reorged out. This is not a bug in your function; "
     "report the height to whoever maintains the source table, and rerun it once the table has "
     "the canonical block."),
    (_NODE_UNAVAILABLE,
     "a chain node RPC your function made failed on the server side (gateway timeout / 5xx). This "
     "is not a bug in your function; " + _RERUN[0].lower() + _RERUN[1:-1] + " once the node "
     "recovers."),
)

# A row the comparison cannot hash: which rows those are depends on the data, like CALL_FAILED.
_COMPARISON_ROW_FAILURE = re.compile(r"hash bundle \d+ rows|bundle digest row \d+", re.IGNORECASE)

# The comparing write modes (if_changed / verify_only) report every failure of their own as
# PLUGIN_FAILED, whose plain meaning ("the rows do not fit the target table") points the wrong
# way for them; the worker's message is the only thing that tells them apart.
_PLUGIN_FAILED_BY_MESSAGE = (
    (re.compile(r"cannot compare", re.IGNORECASE),
     "this table cannot be compared, so nothing was written: if_changed / verify_only only work "
     "on an event or state table with a block_timestamp column and an id type the comparison "
     "supports (the message names what is missing). A rerun will not help; use the default mode "
     "for this table."),
    (_COMPARISON_ROW_FAILURE,
     "hashing this bundle's rows for the comparison failed, so nothing was written. Usually a row "
     "your function returned cannot be compared: it has no block_id to place it by, its block is "
     "not in chain.block for this bundle, or one of its values cannot be hashed exactly. The "
     "message names the row and the reason."),
    (re.compile(r"get bundle digest|read blocks \d+\.\.\d+ of chain\.block", re.IGNORECASE),
     "reading what BlockDB holds for this bundle (its stored digest, or the chain.block rows used "
     "to fill in block columns) failed, so nothing was compared or written. " + _RERUN
     + " If it keeps failing, the message says why."),
)

_BY_MESSAGE = {
    "CALL_FAILED": _CALL_FAILED_BY_MESSAGE,
    "PLUGIN_FAILED": _PLUGIN_FAILED_BY_MESSAGE,
}


def meaning(code, message="") -> str:
    """The plain-words meaning of a failure code, or "" for one we have nothing to say about.

    `message` (the failure message) refines two codes. CALL_FAILED: a node RPC failing on the
    server side, or a block the node says is not canonical, gets its own explanation instead of
    "fix the function". PLUGIN_FAILED: the failures of the comparing write modes get theirs
    instead of "the rows do not fit the target table".
    """
    if message:
        for pattern, text in _BY_MESSAGE.get(code, ()):
            if pattern.search(str(message)):
                return text
    return _MEANINGS.get(code or "", "")


def is_comparison_row_failure(code, message="") -> bool:
    """A comparing write mode failed on rows it cannot hash -- data, not configuration."""
    return code == "PLUGIN_FAILED" and bool(_COMPARISON_ROW_FAILURE.search(str(message or "")))


def with_meaning(code, message="") -> str:
    """`CODE (meaning)` when there is one, else the bare code."""
    m = meaning(code, message)
    return f"{code} ({m})" if m else str(code)


def meaning_lines(codes, indent: str = "    ") -> list:
    """One `CODE: meaning` line per known code, in the order given, for a summary."""
    seen, out = set(), []
    for code in codes:
        m = meaning(code)
        if m and code not in seen:
            seen.add(code)
            out.append(f"{indent}{code}: {m}")
    return out


SHORT_MESSAGE_CHARS = 300


def one_line(message, limit: int = SHORT_MESSAGE_CHARS) -> str:
    """A failure message squeezed onto one line for a summary or a progress line.

    The worker's message can be a whole traceback; a backfill prints one line per failed bundle,
    so the full text stays on `task_result.failure_message` and the summaries carry this.
    """
    text = " ".join(str(message or "").split())
    return text if len(text) <= limit else text[:limit - 3] + "..."
