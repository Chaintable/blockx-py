"""result handler -- maps to a task's resultHandler.type / resultHandler.config.

Four protocol names (one per entry in the blockx server-side registry):
    BlockTableWriteHandler   writes a block table (L2). The block cluster writes block by
                             block, the bundle cluster writes a whole bundle at a time; two
                             implementations share the name and the **same config**, because
                             the anchor now comes from the task's call config.
    NormalTableWriteHandler  writes a normal table (L1); present in both clusters.
    TimeTableWriteHandler    writes a time table; present in both clusters with the same config.
    ReturnValueHandler       returns results to the client instead of writing a table; only
                             the block cluster has it.

debug resolution: an explicit True/False wins; when omitted (None) the env var `BLOCKDB_DEBUG`
is read -- the same switch blockdb-py uses, so env=1 turns on the whole SDK chain at once.
"""

import os

from blockx._call_config import _json_dumps


def _env_debug() -> bool:
    return os.environ.get("BLOCKDB_DEBUG", "").lower() in ("1", "true", "yes", "on")


# condition.policy aliases -> wire enum values (PascalCase, matching the backend).
# Bare UpdateIfSmaller / UpdateIfLarger are accepted, as are the if_smaller / smaller spellings
# used by blockdb-py's upsert_rows(condition=("col","if_smaller")).
_POLICY_ALIASES = {
    "updateifsmaller": "UpdateIfSmaller",
    "ifsmaller": "UpdateIfSmaller",
    "smaller": "UpdateIfSmaller",
    "updateiflarger": "UpdateIfLarger",
    "iflarger": "UpdateIfLarger",
    "larger": "UpdateIfLarger",
}


def _normalize_policy(policy) -> str:
    key = "".join(ch for ch in str(policy).lower() if ch.isalnum())
    if key not in _POLICY_ALIASES:
        raise ValueError(
            "condition.policy must be UpdateIfSmaller / UpdateIfLarger"
            f" (or the aliases if_smaller / if_larger), got {policy!r}"
        )
    return _POLICY_ALIASES[key]


def _normalize_condition(condition):
    """condition -> {"column", "policy"} | None.

    Three spellings are accepted:
      - None                      -> None (no condition field on the wire at all)
      - (column, policy)           tuple / list
      - {"column":.., "policy":..} dict
    """
    if condition is None:
        return None
    if isinstance(condition, dict):
        column = condition.get("column")
        policy = condition.get("policy")
    elif isinstance(condition, (tuple, list)) and len(condition) == 2:
        column, policy = condition
    else:
        raise ValueError(
            "condition must be (column, policy) or {'column':.., 'policy':..}, "
            f"got {condition!r}"
        )
    if not column:
        raise ValueError("condition.column must not be empty")
    if column == "id":
        raise ValueError("condition.column must not be the primary key 'id'")
    return {"column": column, "policy": _normalize_policy(policy)}


DIRECT = "direct"
IF_CHANGED = "if_changed"
VERIFY_ONLY = "verify_only"
_WRITE_MODES = (DIRECT, IF_CHANGED, VERIFY_ONLY)


def _normalize_mode(mode) -> str:
    """None / "" -> "direct"; anything outside the three modes raises."""
    if mode is None or mode == "":
        return DIRECT
    if mode not in _WRITE_MODES:
        raise ValueError(
            f"mode must be one of {', '.join(_WRITE_MODES)} (or None for direct), got {mode!r}")
    return mode


class BlockTableWriteHandler:
    """Maps to a task's resultHandler.type = "BlockTableWriteHandler".

    Writes a [block table (L2)]. The same protocol name has two write implementations across the
    clusters, assembled server-side by worker deployment shape (blockx
    internal/worker/app/app.go newPluginRegistry): the block cluster writes one block, the bundle
    cluster writes a whole bundle.

    wire: {"target": str, "mode"?: str, "debug"?: true}

    **It carries no block or bundle of its own.** The writer reads the anchor off the same task's
    call config -- `BlockCallConfig.blockId` or `BundleCallConfig.bundleId` -- so the two cannot
    disagree, and which cluster the task belongs on is decided once, by the call config. Pairing
    it with a `DirectCallConfig` leaves no anchor to read and is rejected before the task is sent.

    mode (bundle tasks only):
      - "direct" (default; None and "" mean the same): write the bundle as is.
      - "if_changed": compare with what the target table holds for the bundle and write only when
        it differs; the handler result carries `is_matched`.
      - "verify_only": compare and never write; the handler result carries `is_matched`.
    "direct" is left off the wire, so a default handler sends exactly what it always did; the
    worker rejects an explicit `"mode": ""`, so it is never sent. The block cluster only writes
    directly, so any other mode paired with a `BlockCallConfig` is rejected before the task is
    sent.

    What the bundle cluster does with the two comparing modes:
      - debug never writes: a comparing mode still compares (if_changed as verify_only) and
        returns `is_matched` next to the preview's `written_rows` / `finish_time`; a worker up to
        blockx v1.0.120 only previews under debug and returns no `is_matched`;
      - only an event or state table with a `block_timestamp` column (and an id type the
        comparison supports) can be compared; any other table fails the task before the function
        runs, and a rerun will not help;
      - "the same" means the bundle's stored digest is complete (all of its heights are recorded)
        and equals the hash of the new rows after BlockDB's own dedup;
      - a stored digest that cannot be read fails the task -- if_changed never falls back to a
        direct write.
    These failures come back as PLUGIN_FAILED; `blockx._failure_codes.meaning(code, message)`
    tells them apart.
    """

    def __init__(self, target=None, debug=None, mode=None):
        self.target = getattr(target, "name", target) if target else ""
        self.debug = _env_debug() if debug is None else bool(debug)
        self.mode = _normalize_mode(mode)

    def to_dict(self) -> dict:
        if not self.target:
            raise ValueError("BlockTableWriteHandler needs a target table")
        d = {"target": self.target}
        if self.mode != DIRECT:
            d["mode"] = self.mode
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockTableWriteHandler"


class ReturnValueHandler:
    """Maps to a task's resultHandler.type = "ReturnValueHandler".

    For backfill / offline batch runs: collects everything the function returns into
    PluginResult.result and hands it back to the client (no table write). The config is empty.

    Warning: only the block cluster registers it (it is absent from the bundle worker profile),
    so any task carrying it is routed to the block cluster; see BLOCK_ONLY_HANDLERS in _task.py.
    """

    def to_dict(self) -> dict:
        return {}

    def to_proto_config(self) -> bytes:
        return b"{}"

    def to_proto_type(self) -> str:
        return "ReturnValueHandler"


class NormalTableWriteHandler:
    """Maps to a task's resultHandler.type = "NormalTableWriteHandler".

    Asynchronously upserts the dicts a function returns into a [normal table (L1)] in batches --
    it completes the path where the trigger is a block table but the target is a normal table
    (BlockTableWriteHandler can only write block tables / L2, never L1).

    Both clusters register it with the same config (no block/bundle identity); only the server
    implementation differs: the block cluster uses TableWriteService.UpsertRows, the bundle
    cluster uses BatchWrite.

    wire schema:
        {"target": str,
         "condition"?: {"column": str, "policy": "UpdateIfSmaller"|"UpdateIfLarger"}}

    condition is optional:
      - omitted -> no condition field on the wire at all, a plain upsert (overwrite by id).
      - given   -> conditional update: overwrite only when the new value is smaller / larger
        than the stored one in that column, which makes out-of-order and replayed writes
        idempotent (same semantics as blockdb-py's
        upsert_rows(condition=("col","if_smaller"))).

    condition spellings (any of these; policy case and the if_ prefix are both tolerated):
        condition=("ts", "UpdateIfSmaller")
        condition=("ts", "if_smaller")
        condition={"column": "ts", "policy": "UpdateIfLarger"}

    L2 -> L1 backfill: no handler carries a bundle identity any more, so the same instance is
    handed to every bundle -- the source is still read from L2 bundle by bundle, and every
    bundle's function results are upserted into the same L1 table (concurrent bundle writes stay
    idempotent through id overwrite + condition).
    """

    def __init__(self, target=None, condition=None, debug=None):
        self.target = getattr(target, "name", target) if target else ""
        # Normalise and validate at construction so mistakes surface in the user's setup code
        self.condition = _normalize_condition(condition)
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {"target": self.target}
        if self.condition is not None:
            d["condition"] = dict(self.condition)
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "NormalTableWriteHandler"


class TimeTableWriteHandler:
    """Maps to a task's resultHandler.type = "TimeTableWriteHandler".

    Writes the points a function returns into a [time table] -- the table kind that records one
    id's value along physical time (blockdb-py's `TimeTable`), as opposed to along block height.

    Both clusters register it with the same config (no block/bundle identity, so nothing to
    instantiate per bundle); only the server implementation differs, and the cluster picks it,
    not the caller: the block cluster makes one realtime
    `TimeWriteService.UpsertTimeRows(sync=false)` call, the bundle cluster submits one BatchWrite
    `time_upsert` job (its `job_id` comes back in `TaskResult.handler_result`).

    wire schema:
        {"target": str}

    `condition` / `sync` / `writeMode` / `timeAt` are deliberately absent (blockx design doc
    "TimeTableWriteHandler plugin design" §1.1): the time-table BatchWrite strategy has no conditional
    update, the write mode follows the cluster, and time belongs to each row rather than to the
    handler.

    **The row contract lives in the function's return value**, and the server enforces it before
    anything is written (blockx internal/plugin/event/batchwrite.ValidateTimeUpsertRow):

      - every row carries `id`, `time_at` and `value`, all three non-null;
      - `time_at` is an RFC3339 **string** ("2026-08-31T10:15:00Z"); an epoch int or a datetime
        is rejected;
      - `value` is a JSON number;
      - **all rows of one task share one `time_at`** -- the block cluster puts the first row's
        time on the realtime request, so a row that disagrees fails the whole task (on both
        clusters: `PLUGIN_FAILED`, before anything is written). Splitting one task's output
        across several timestamps is not supported; emit one task per point in time.

    Returning `None` from a call means "no row", and a task whose calls all return nothing
    succeeds without calling BlockDB at all.

    An extra field is the one thing the contract forbids that nothing actually rejects: the
    bundle path encodes by table schema and drops it, and the realtime path ignores it as
    well. Return exactly the three fields anyway -- that
    tolerance is not part of the protocol.

    Success means BlockDB accepted the request / the job was committed -- not that the point is
    stored: the server still aligns it into a time bucket (by data age: minute within 3 days,
    hour within 100 days, day beyond) and keeps only the largest `time_at` in each bucket, so
    backfilled history loses resolution silently. Check `<table>._write` for the real outcome.
    """

    def __init__(self, target=None, debug=None):
        self.target = getattr(target, "name", target) if target else ""
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {"target": self.target}
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "TimeTableWriteHandler"
