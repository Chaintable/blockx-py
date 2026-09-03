"""result handler -- maps to a task's resultHandler.type / resultHandler.config.

Four protocol names (one per entry in the blockx server-side registry):
    BlockTableWriteHandler   writes a block table (L2). The block cluster writes block by
                             block, the bundle cluster writes a whole bundle at a time; two
                             implementations share the name, and whether the config carries
                             `block` or `blockBundle` must follow the cluster.
    NormalTableWriteHandler  writes a normal table (L1); present in both clusters.
    TimeTableWriteHandler    writes a time table; present in both clusters with the same config.
    ReturnValueHandler       returns results to the client instead of writing a table; only
                             the block cluster has it.

debug resolution: an explicit True/False wins; when omitted (None) the env var `BLOCKDB_DEBUG`
is read -- the same switch blockdb-py uses, so env=1 turns on the whole SDK chain at once.
"""

import os

from blockx._call_config import _block_to_dict, _json_dumps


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


class BlockTableWriteHandler:
    """Maps to a task's resultHandler.type = "BlockTableWriteHandler".

    Writes a [block table (L2)]. The same protocol name has two write implementations
    across the clusters, **assembled server-side by worker deployment shape**
    (blockx internal/worker/app/app.go newPluginRegistry), and the config shape must follow:

      - `block=<Block>`      -> per-block write on the block cluster
        wire: {"targetTable": str, "block": {"id", "height", "timestamp"}}
      - `block_bundle=<int>` -> bundle-batched write on the bundle cluster (BatchWrite job)
        wire: {"targetTable": str, "blockBundle": {"number": n}}

    Passing both raises at construction. Passing neither is the **template state**, which
    backfill / pipeline instantiate per block or per bundle via `for_bundle(n)` / `for_block(blk)`;
    submitting a template raises in to_dict() rather than emitting a config the server would
    reject.

    Warning: sending the wrong shape to a cluster is not rejected at submit time -- every call
    runs first and only the writer stage reports "missing block" / "config missing blockBundle",
    burning the compute for nothing. That is why `Task.submit` validates the shape against the
    target cluster before sending the RPC (see _task.py).
    """

    def __init__(self, targetTable=None, block=None, block_bundle=None, debug=None):
        if block is not None and block_bundle is not None:
            raise ValueError(
                "BlockTableWriteHandler's block and block_bundle are mutually exclusive: "
                "block=<Block> means per-block writes on the block cluster, block_bundle=<int> "
                "means batched writes on the bundle cluster. Pass exactly one."
            )
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        self.block = block
        self.block_bundle = block_bundle
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        if self.block is None and self.block_bundle is None:
            raise ValueError(
                "This BlockTableWriteHandler is still a template (neither block nor block_bundle "
                "is set) and cannot be submitted: pass block=<Block> for realtime block-table "
                "writes, block_bundle=<int> for backfill, or let backfill / Pipeline instantiate "
                "it via for_bundle(n) / for_block(blk)."
            )
        d = {"targetTable": self.targetTable}
        if self.block_bundle is not None:
            d["blockBundle"] = {"number": self.block_bundle}
        else:
            d["block"] = _block_to_dict(self.block)
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def for_bundle(self, number: int) -> "BlockTableWriteHandler":
        """Instantiate for a bundle number (called per bundle by backfill)."""
        if self.block is not None:
            raise ValueError(
                "This BlockTableWriteHandler is already bound to a single block, so for_bundle() "
                "is not available: for backfill pass a template BlockTableWriteHandler(targetTable=...) "
                "with no block."
            )
        return BlockTableWriteHandler(
            targetTable=self.targetTable, block_bundle=number, debug=self.debug,
        )

    def for_block(self, block) -> "BlockTableWriteHandler":
        """Instantiate for a single block (called per block by the realtime / catch-up paths)."""
        if self.block_bundle is not None:
            raise ValueError(
                "This BlockTableWriteHandler is already bound to a block_bundle, so for_block() "
                "is not available."
            )
        return BlockTableWriteHandler(
            targetTable=self.targetTable, block=block, debug=self.debug,
        )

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
        {"targetTable": str,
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

    L2 -> L1 backfill: this handler has nothing to do with bundles (its config carries no
    number), so the same instance can be handed straight to backfill_block_bundles -- the
    source is still read from L2 bundle by bundle, and every bundle's function results are
    upserted into the same L1 table (concurrent bundle writes stay idempotent through id
    overwrite + condition). backfill calls for_bundle(n) per bundle, which here returns self.
    """

    def __init__(self, targetTable=None, condition=None, debug=None):
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        # Normalise and validate at construction so mistakes surface in the user's setup code
        self.condition = _normalize_condition(condition)
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {"targetTable": self.targetTable}
        if self.condition is not None:
            d["condition"] = dict(self.condition)
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def for_bundle(self, number: int) -> "NormalTableWriteHandler":
        """Bundles are irrelevant here, so the same config is reused for every bundle; returns
        self to satisfy backfill's handler.for_bundle(n) protocol (cf. BlockTableWriteHandler)."""
        return self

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
        {"targetTable": str}

    `condition` / `sync` / `writeMode` / `timeAt` are deliberately absent (blockx design doc
    "TimeTableWriteHandler 插件设计" §1.1): the time-table BatchWrite strategy has no conditional
    update, the write mode follows the cluster, and time belongs to each row rather than to the
    handler.

    **The row contract lives in the function's return value**, and the server enforces it before
    anything is written (blockx internal/plugin/event/batchwrite.ValidateTimeUpsertRow):

      - every row carries `id`, `time_at` and `value`, all three non-null;
      - `time_at` is an RFC3339 **string** ("2026-08-31T10:15:00Z"); an epoch int or a datetime
        is rejected;
      - `value` is a JSON number;
      - **all rows of one task share one `time_at`** -- the block cluster puts the first row's
        time on the realtime request, so a row that disagrees fails the whole task (measured on
        both clusters: `PLUGIN_FAILED`, before anything is written). Splitting one task's output
        across several timestamps is not supported; emit one task per point in time.

    Returning `None` from a call means "no row", and a task whose calls all return nothing
    succeeds without calling BlockDB at all.

    An extra field is the one thing the contract forbids that nothing actually rejects: the
    bundle path encodes by table schema and drops it, and the realtime path was measured to
    ignore it as well (prod, 2026-09-03). Return exactly the three fields anyway -- that
    tolerance is not part of the protocol.

    Success means BlockDB accepted the request / the job was committed -- not that the point is
    stored: the server still aligns it into a time bucket (by data age: minute within 3 days,
    hour within 100 days, day beyond) and keeps only the largest `time_at` in each bucket, so
    backfilled history loses resolution silently. Check `<table>._write` for the real outcome.
    """

    def __init__(self, targetTable=None, debug=None):
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {"targetTable": self.targetTable}
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def for_bundle(self, number: int) -> "TimeTableWriteHandler":
        """The config carries no bundle identity, so every bundle reuses this instance; returns
        self to satisfy backfill's handler.for_bundle(n) protocol (cf. NormalTableWriteHandler)."""
        return self

    def to_proto_type(self) -> str:
        return "TimeTableWriteHandler"
