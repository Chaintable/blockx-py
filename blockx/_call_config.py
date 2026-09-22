"""Call configs — a task's functionCallConfig.type / .config.

Three shapes, one per way of naming what to run over:

    BlockCallConfig(block_id, sources)    one block   -> the block cluster
    BundleCallConfig(bundle_id, sources)  one bundle  -> the bundle cluster
    DirectCallConfig(func_id, args_list)  no chain data at all, just argument lists

A `sources` entry:

    {
        "table_id":  BlockTable | str,   # the source table (a table object contributes .name)
        "func_id":   str,                # a **registered** function id
        "args_tmpl": list,               # positional args; put ROW where the source row goes
        "operator":  Operator | dict,    # optional filter / dedup plan from blockdb.operator
    }

**The scan configs take a registered `func_id` only** -- inline source code is not accepted by
the worker's block/bundle builders. `DirectCallConfig` still takes a callable or source text,
which is what makes it the one to reach for when trying something out.

The anchor lives here and nowhere else: a write handler reads the block id / bundle id off the
task's call config rather than carrying its own copy, so the two can no longer disagree.
"""

import datetime as _dt
import inspect
import json
import textwrap

from blockx.function import Function


class _Row(str):
    """Type of `ROW`: a string that serialises to `${source table name}` (see _expand_row)."""

    __slots__ = ()

    def __repr__(self):
        return "ROW"


# Source-row placeholder: put it in args_tmpl to say "pass the source table's row here".
# On the wire it is spelled `${source table name}`, but a source has exactly one table, so the
# name is redundant -- users would have to write `f"${{{table}}}"` (three braces, courtesy of
# f-strings) and a typo in the table name would not even raise. Hence the constant:
#     args_tmpl=[chain_id, ROW]
# The position is up to the user (existing functions put the row first or second); the SDK only
# substitutes, it never reorders.
# The hand-written `"${chain.trace.eth}"` spelling still works and produces identical wire output.
ROW = _Row("${__source_row__}")


def _expand_row(value, table_name):
    """Replace ROW in args_tmpl with `${source table name}` (recurses into list/tuple/dict,
    which is rarely needed)."""
    if isinstance(value, _Row):
        if not table_name:
            raise ValueError("ROW is expanded into ${source table name} using the source's "
                             "table, but this source has no table_id")
        return "${%s}" % table_name
    if isinstance(value, list):
        return [_expand_row(v, table_name) for v in value]
    if isinstance(value, tuple):
        return tuple(_expand_row(v, table_name) for v in value)
    if isinstance(value, dict):
        return {k: _expand_row(v, table_name) for k, v in value.items()}
    return value


def _json_default(o):
    """Business arguments occasionally carry datetime / bytes; convert those to JSON-safe types
    on the user's behalf.

    datetimes become RFC3339 strings (the same convention as blockdb timestamps); naive values
    are treated as UTC and '+00:00' is normalised to 'Z'.
    """
    if isinstance(o, _dt.datetime):
        if o.tzinfo is None:
            o = o.replace(tzinfo=_dt.timezone.utc)
        s = o.isoformat()
        return s[:-6] + "Z" if s.endswith("+00:00") else s
    if isinstance(o, (bytes, bytearray)):
        return "0x" + o.hex()
    raise TypeError(f"Type {type(o).__name__} is not JSON serializable")


def _json_dumps(d) -> bytes:
    return json.dumps(d, ensure_ascii=False, default=_json_default).encode("utf-8")


def _callable_to_source(func) -> str:
    """Take a Python callable's source and append an `_ = <name>` alias line.

    The server treats the function named `_` as the entry point (see the sample task in
    docs/blockx-grpc-tutorial.md), so whatever the original function is called, an alias is
    added pointing at it; a function already named `_` is left alone.
    """
    src = inspect.getsource(func)
    src = textwrap.dedent(src)
    name = getattr(func, "__name__", "")
    if name and name != "_":
        src = src.rstrip() + f"\n\n_ = {name}\n"
    return src


def _resolve_func_id(source: dict) -> str:
    """A source's registered function id.

    Inline code is deliberately not accepted here: the worker's block and bundle scan builders
    take a registered id and nothing else, and a task carrying source code is rejected before any
    call runs. `DirectCallConfig` is the one that still takes a callable or source text.
    """
    func_id = source.get("func_id")
    if isinstance(func_id, Function) or callable(func_id):
        raise TypeError(
            "func_id takes a **registered** function id (a string); this source got "
            f"{type(func_id).__name__}. The block and bundle builders do not accept inline code -- "
            "publish the function first, or use DirectCallConfig, which does.")
    if not func_id:
        raise ValueError("every source needs a func_id (a registered function id)")
    return str(func_id)


def _source_to_dict(source: dict) -> dict:
    """One `sources` entry -> its wire form.

    Both scan builders read the same four keys, so block and bundle share this.
    """
    table = source.get("table_id")
    table_name = getattr(table, "name", table) if table is not None else ""
    if not table_name:
        raise ValueError("every source needs a table_id")

    entry = {
        "table_id": table_name,
        "func_id": _resolve_func_id(source),
    }
    args_tmpl = source.get("args_tmpl")
    if args_tmpl:
        entry["args_tmpl"] = _expand_row(list(args_tmpl), table_name)
    op = _normalize_operator(source.get("operator"))
    if op is not None:
        entry["operator"] = op
    for passthrough in ("bundleBucket", "forceResultCache"):
        if source.get(passthrough):
            entry[passthrough] = source[passthrough]
    return entry


def _normalize_operator(op):
    """Normalise the operator field so a JSON string from filter() is not json.dumps'd twice.

    Three spellings are accepted and produce the same result (a nested object on the wire):
      - an object with to_dict() (what blockdb.operator's filter / dedup return)
      - an already parsed / hand-written dict
      - a JSON string
    """
    if not op:
        return None
    if hasattr(op, "to_dict"):
        return op.to_dict()
    if isinstance(op, str):
        return json.loads(op)
    return op


def _sources_to_dict(sources) -> list:
    return [_source_to_dict(dict(s)) for s in sources]


class BlockCallConfig:
    """One block's worth of work: read each source table at `block_id`, call its function per row.

    wire: type `BlockCallConfig`, config `{"blockId": str, "sources": [...]}`
    """

    def __init__(self, block_id=None, sources=None):
        if block_id is not None and not isinstance(block_id, str):
            raise TypeError(
                "block_id takes the block id string (e.g. a WorldStateReadyEvent's "
                f".block_id), not a {type(block_id).__name__}. The old Block object "
                "this used to accept -- and silently pull .id off of -- is gone; a "
                "caller that still has {id, height, timestamp} needs its ['id']."
            )
        self.block_id = block_id or ""
        self.sources = list(sources or [])

    def to_dict(self) -> dict:
        return {"blockId": self.block_id, "sources": _sources_to_dict(self.sources)}

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockCallConfig"


class BundleCallConfig:
    """One bundle's worth of work (a thousand blocks), read from the source tables' parquet.

    Each source reports only its **table identity**: the worker takes (table_id, bundle_id) and
    resolves that bundle's data files itself. The SDK never touches S3.

    wire: type `BundleCallConfig`, config `{"bundleId": int, "sources": [...]}`
    """

    def __init__(self, bundle_id=None, sources=None):
        self.bundle_id = bundle_id
        self.sources = list(sources or [])

    def to_dict(self) -> dict:
        return {"bundleId": self.bundle_id, "sources": _sources_to_dict(self.sources)}

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BundleCallConfig"


class BundleCallConfigTemplate:
    """A BundleCallConfig with the sources filled in but no bundle id yet.

    Backfill instantiates one per bundle through `for_bundle(n)`; purely local, no IO.
    """

    def __init__(self, sources=None):
        self.sources = list(sources or [])

    def for_bundle(self, bundle_id: int) -> BundleCallConfig:
        return BundleCallConfig(bundle_id=bundle_id, sources=list(self.sources))


class DirectCallConfig:
    """Call one function over argument lists, with no chain data involved.

    Each entry of `args_list` is one call's positional arguments. `func_id` takes a registered id,
    and **unlike the scan configs also a callable or source text** -- the worker's direct builder
    keeps its inline path, which is what makes this the one for trying something out.

    wire: type `DirectCallConfig`, config `{"function": str, "code"?: {...}, "callList": [[...]]}`
    (the payload keys are the server's existing ones; only the type name was renamed.)
    """

    def __init__(self, func_id=None, args_list=None):
        self.func_id = func_id
        self.args_list = list(args_list or [])

    def to_dict(self) -> dict:
        function_id, code = "", {"sourceCode": ""}
        f = self.func_id
        if isinstance(f, Function):
            resolved = f.to_trigger_dict()
            function_id = resolved.get("functionId", "")
            code = resolved.get("code") or code
        elif callable(f):
            code = {"sourceCode": _callable_to_source(f)}
        elif f:
            function_id = str(f)
        return {
            "function": function_id,
            "code": code,
            "callList": [list(args) for args in self.args_list],
        }

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "DirectCallConfig"
