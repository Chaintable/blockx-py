"""BlockTableCallConfig — maps to a task's functionCallConfig.config.

triggerSources schema (v1.0, matching the task JSON examples in docs/blockx-grpc-tutorial.md):
    [{
        table:  BlockTable | str,        # table name (serialised as .name)
        func:   Function | str | None,   # business function; Function = inline code, str = functionId, None = empty
        functionId: str,                 # or pass functionId directly and skip func
        code:   str | None,              # passing source_code directly also works
        params: list,                    # positional args; put SOURCE_ROW where the source row goes
        operator: str | dict,            # condition AST emitted by filter() (untested in v1, may be empty)
    }, ...]

Serialised form (to_dict):
    {
        "block": {"id", "height", "timestamp"},
        "triggerSources": [
            {
                "table":      str,
                "functionId": str,
                "code":       {"sourceCode": str},
                "params":     [...],
            }, ...
        ]
    }

to_proto_type() returns "BlockTableCallConfig" (the functionCallConfig.type of the task JSON).
"""

import datetime as _dt
import inspect
import json
import textwrap

from blockx.function import Function


class _SourceRow(str):
    """Type of `SOURCE_ROW`: a string that serialises to `${source table name}` (see
    _expand_source_row)."""

    __slots__ = ()

    def __repr__(self):
        return "SOURCE_ROW"


# Source-row placeholder: put it in params to say "pass the source table's row here".
# On the wire it is spelled `${source table name}`, but a trigger has exactly one source table,
# so the name is redundant -- users would have to write `f"${{{table}}}"` (three braces, courtesy
# of f-strings) and a typo in the table name would not even raise. Hence the constant:
#     params=[chain_id, SOURCE_ROW]
# The position is up to the user (existing functions put the row first or second); the SDK only
# substitutes, it never reorders.
# The old hand-written `"${chain.trace.eth}"` spelling still works and produces identical wire output.
SOURCE_ROW = _SourceRow("${__source_row__}")


def _expand_source_row(value, table_name):
    """Replace SOURCE_ROW in params with `${source table name}` (recurses into list/tuple/dict,
    which is rarely needed)."""
    if isinstance(value, _SourceRow):
        if not table_name:
            raise ValueError("SOURCE_ROW is expanded into ${source table name} using the "
                             "trigger's table, but this trigger has no table")
        return "${%s}" % table_name
    if isinstance(value, list):
        return [_expand_source_row(v, table_name) for v in value]
    if isinstance(value, tuple):
        return tuple(_expand_source_row(v, table_name) for v in value)
    if isinstance(value, dict):
        return {k: _expand_source_row(v, table_name) for k, v in value.items()}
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


def _block_to_dict(block) -> dict:
    if block is None:
        return {}
    if isinstance(block, dict):
        return dict(block)
    return {
        "id": getattr(block, "id", ""),
        "height": getattr(block, "height", 0),
        "timestamp": getattr(block, "timestamp", ""),
    }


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


def _resolve_func(t: dict) -> dict:
    """Extract functionId / code from a trigger entry; sources are func / functionId / code."""
    func = t.get("func")
    if isinstance(func, Function):
        return func.to_trigger_dict()
    if isinstance(func, str):
        return {"functionId": func}
    if callable(func):
        return {"functionId": "", "code": {"sourceCode": _callable_to_source(func)}}

    function_id = t.get("functionId", "") or ""
    code = t.get("code")
    if isinstance(code, dict):
        source_code = code.get("sourceCode", "")
    else:
        source_code = code or ""

    out = {"functionId": function_id}
    if source_code:
        out["code"] = {"sourceCode": source_code}
    return out


def _normalize_operator(op):
    """Normalise the operator field so a JSON string from filter() is not json.dumps'd twice.

    Three spellings are accepted and produce the same result (a nested object on the wire):
      - the JSON string emitted by filter()   -> parsed back into a dict with json.loads
      - an already parsed / hand-written dict  -> passed through (existing usage keeps working)
      - an object with to_dict() (e.g. Operator) -> to_dict() is called
    """
    if not op:
        return None
    if hasattr(op, "to_dict"):
        return op.to_dict()
    if isinstance(op, str):
        return json.loads(op)
    return op


def _trigger_to_dict(t: dict) -> dict:
    table = t.get("table")
    table_name = getattr(table, "name", table) if table is not None else ""
    entry = {"table": table_name}
    entry.update(_resolve_func(t))
    if "code" not in entry:  # the server's parser needs a code field; add an empty source too
        entry["code"] = {"sourceCode": ""}
    entry["params"] = _expand_source_row(list(t.get("params") or []), table_name)
    op = _normalize_operator(t.get("operator"))
    if op is not None:
        entry["operator"] = op
    return entry


class BlockTableCallConfig:
    def __init__(self, block=None, triggerSources=None):
        self.block = block
        self.triggerSources = list(triggerSources or [])

    def to_dict(self) -> dict:
        return {
            "block": _block_to_dict(self.block),
            "triggerSources": [_trigger_to_dict(t) for t in self.triggerSources],
        }

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockTableCallConfig"


class InputsCallConfig:
    """Maps to a task's functionCallConfig.type = "InputsCallConfig".

    For backfill / offline batch runs: pass func plus a callList where each row is one set of
    positional args.

    wire schema (confirmed by the server team, see docs/init_run.md):
        {"function": "",                                    # empty functionId means use sourceCode
         "code": {"sourceCode": "def _(...):\n    ..."},    # the entry function is named _
         "callList": [[arg1, arg2, ...], ...]}
    """

    def __init__(self, func=None, callList=None):
        self.func = func
        self.callList = list(callList or [])

    def to_dict(self) -> dict:
        # _resolve_func returns {"functionId": ..., "code": {"sourceCode": ...}}
        # while the wire field here is "function", so rename it once
        entry = _resolve_func({"func": self.func})
        function_id = entry.get("functionId", "")
        code = entry.get("code") or {"sourceCode": ""}
        return {
            "function": function_id,
            "code": code,
            "callList": list(self.callList),
        }

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "InputsCallConfig"


def _bundle_trigger_to_dict(t: dict) -> dict:
    """Bundle trigger source -> wire dict.

    Input entry:
        {table, func/functionId/code, params, operator?}
    Output wire form (matching blockx's BundleScanBuilderDecl):
        {"tableId": "chain.trace.eth",
         "function": <functionId>, "code"?: {"sourceCode": ...},
         "param": [...], "operator"?: {...}}

    - tableId is only the **source table identity**: the backend takes (tableId,
      blockBundle.number) and resolves that bundle's data files itself. The SDK never touches
      S3 -- it used to resolve full parquet paths via iceberg and stuff them into bundleBucket,
      and that whole path (SDK-side iceberg / pre-resolution / spark pre-filtering) is retired.
    - func resolution reuses _resolve_func; the wire keys are the singular function/param (the
      same functionId->function rename InputsCallConfig does).
    """
    table = t.get("table")
    table_name = getattr(table, "name", table) if table is not None else ""
    entry = {"tableId": table_name}

    resolved = _resolve_func(t)
    entry["function"] = resolved.get("functionId", "")
    if "code" in resolved:
        entry["code"] = resolved["code"]

    entry["param"] = _expand_source_row(
        list(t.get("params") or t.get("param") or []), table_name)

    op = _normalize_operator(t.get("operator"))
    if op is not None:
        entry["operator"] = op
    return entry


class BlockBundleCallConfig:
    """Maps to a task's functionCallConfig.type = "BlockBundleCallConfig".

    Bundle-granularity batch compute: every triggerSource reports only the **source table name**
    (tableId), and the blockx backend locates that bundle's data files by (tableId,
    blockBundle.number) and runs the function.

    wire schema:
        {"blockBundle": {"number": n},
         "triggerSources": [{"tableId", "function"/"code", "param", "operator"?}, ...]}
    """

    def __init__(self, number=None, triggerSources=None):
        self.number = number
        self.triggerSources = list(triggerSources or [])

    def to_dict(self) -> dict:
        return {
            "blockBundle": {"number": self.number},
            "triggerSources": [_bundle_trigger_to_dict(t) for t in self.triggerSources],
        }

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockBundleCallConfig"


class BlockBundleCallConfigTemplate:
    """A BlockBundleCallConfig template without a number.

    The user fills in triggerSources (source table / function / param / operator?), and
    backfill_block_bundles calls for_bundle(n) per bundle to instantiate a config with a number.
    """

    def __init__(self, triggerSources=None):
        self.triggerSources = list(triggerSources or [])

    def for_bundle(self, number: int) -> BlockBundleCallConfig:
        """Instantiate a config carrying a number -- purely local, no IO at all.

        (This used to ask a resolver for each trigger table's parquet paths in that bundle;
        now the backend resolves them from tableId + number, so that step is gone.)
        """
        return BlockBundleCallConfig(
            number=number, triggerSources=list(self.triggerSources))
