"""Run Notebook code with the SDK's network calls replaced by recorders.

    python sandbox.py <answer.py> <config.json>

Every call that would reach a server (tables, Pipeline, tasks, Function calls, subscriptions,
contract reads, notebook arguments) is checked against the real SDK signature, logged, and
answered with a canned value. Pure helpers (Column, filter, ROW, call configs, handlers) are the
real SDK objects. gRPC channels are disabled, so nothing reaches a server. The call log is
printed as one JSON line prefixed with LOG_MARK.
"""
import importlib
import inspect
import json
import sys
import types

LOG_MARK = "@@SANDBOX_LOG@@"
LOG = []
CONFIG = {}
REAL = {}  # recorded name -> the real SDK object it stands in for

# module -> names replaced by recorders; everything else in the module stays real.
RECORDED = {
    "blockdb": ["NormalTable", "EventTable", "StateTable", "TimeTable", "Subscribe", "list_chains", "get_chain"],
    "blockx": ["Pipeline", "TaskBuilder", "Task", "backfill_block_bundles", "LocalTestService", "Router"],
    "blockx.function": ["call", "call_many"],
    "leafage": ["EVM"],
    "chaintable.arguments": ["get_arguments"],
    "chaintable.variables": ["get"],
    "chaintable.opensearch": ["Collection"],
}

HEAD = 26747000  # the chain head the sandbox pretends every chain.* table has reached

CHAINS = [
    {"id": c, "block_tid": f"chain.block.{c}", "tx_tid": f"chain.tx.{c}", "trace_tid": f"chain.trace.{c}",
     "event_tid": f"chain.event.{c}", "state": "ready", "evm_chain_id": n, "logo_url": "", "name": c}
    for c, n in (("eth", 1), ("bsc", 56), ("base", 8453))
]


class Dummy:
    """A permissive return value: attributes, calls, indexing, truth and printing all work."""

    def __init__(self, label="result"):
        self._label = label

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return Dummy(f"{self._label}.{name}")

    def __call__(self, *args, **kwargs):
        return Dummy(f"{self._label}()")

    def __getitem__(self, key):
        return Dummy(f"{self._label}[{key!r}]")

    def __iter__(self):
        return iter(())

    def __len__(self):
        return 0

    def __bool__(self):
        return True

    def __repr__(self):
        return f"<{self._label}>"


def plan_conditions(plan):
    """Flatten a blockdb.operator filter plan into [[column, op, value], ...] joined by and/or."""
    rels = plan.to_dict().get("relations", [])
    names = next((r["read"]["base_schema"]["names"] for r in rels if "read" in r), [])
    out = []

    def walk(node):
        fn = node.get("scalar_function")
        if fn is None:
            if "selection" in node:
                return names[node["selection"]["direct_reference"]["struct_field"]["field"]]
            if "literal" in node:
                return next(iter(node["literal"].values()))
            return node
        args = [walk(a) for a in fn.get("arguments", [])]
        return [fn["function_reference"], *args]

    for r in rels:
        if "filter" in r:
            out.append(walk(r["filter"]["condition"]))
    return out


def jsonable(value):
    from blockx import ROW

    if value is ROW:
        return "ROW"
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, Recorded):
        return {"object": value._qual, "ref": value._ref}
    if hasattr(value, "to_dict") and type(value).__name__ == "_Operator":
        return {"operator": plan_conditions(value)}
    if hasattr(value, "__dict__") and type(value).__module__.split(".")[0] in ("blockdb", "blockx", "leafage"):
        return {"type": type(value).__name__,
                **{k: jsonable(v) for k, v in vars(value).items() if not k.startswith("__")}}
    return repr(value)


def bind(real, args, kwargs):
    """Raise TypeError exactly when the real call would reject these arguments."""
    try:
        sig = inspect.signature(real)
    except (TypeError, ValueError):
        return
    sig.bind(*args, **kwargs)


def log(name, args, kwargs, ref=None):
    entry = {"call": name, "args": jsonable(list(args)), "kwargs": jsonable(kwargs)}
    if ref is not None:
        entry["ref"] = ref
    LOG.append(entry)


def respond(name, args, kwargs, obj=None):
    from blockdb import WorldStateReadyEvent

    init = obj.init if obj is not None else {}
    if name in CONFIG.get("responses", {}):
        return CONFIG["responses"][name]
    if name == "chaintable.arguments.get_arguments":
        return dict(CONFIG.get("arguments", {}))
    if name == "chaintable.variables.get":
        return "stub-secret"
    if name == "blockdb.list_chains":
        return [dict(c) for c in CHAINS]
    if name == "blockdb.get_chain":
        return next((dict(c) for c in CHAINS if c["id"] == args[0]), None)
    if name.endswith(".get_consensus_height"):
        # Official chain tables are at the head; the user's own tables have never been processed.
        return HEAD if str(init.get("table_id", "")).startswith("chain.") else 0
    if name == "blockx.Pipeline.backfill":
        return backfill_result(args, kwargs, init)
    if name == "blockx.Pipeline.update":
        return None  # the real one runs forever
    if name == "blockx.Task.submit":
        from blockx._task import TaskResult, _TaskResultView

        return TaskResult(task_result=_TaskResultView(success=True), handler_result=None, error=None, raw=None)
    if name == "blockx.function.call":
        return f"result-of-{args[0]}"
    if name == "blockx.function.call_many":
        return [f"result-{i}" for i in range(len(args[0]))]
    if name in ("blockdb.Subscribe.listen", "blockdb.Subscribe.listen_events"):
        return iter([WorldStateReadyEvent(f"0x{h:064x}", h, "2026-12-31T00:00:00Z")
                     for h in (26747001, 26747002, 26747003)])
    if name.endswith((".get_many", ".get_block_rows", ".query", ".find", ".scan")):
        return []
    if name.endswith(".scan_iter"):
        return iter(())
    if name.endswith(".get"):
        return None
    return Dummy(name.rsplit(".", 1)[-1])


def backfill_result(args, kwargs, init):
    """A real BackfillResult saying every requested block was processed."""
    from blockx import BackfillResult

    bound = inspect.signature(REAL["blockx.Pipeline"].backfill).bind(None, *args, **kwargs)
    bound.apply_defaults()
    start, end = bound.arguments["start"], bound.arguments["end"]
    last = end if isinstance(end, int) else HEAD
    done = last - start + 1 if isinstance(start, int) else 0
    return BackfillResult(tail_done=max(done, 0), start=start, end=end, target_table=init.get("target"))


def named_init(real_cls, args, kwargs):
    try:
        bound = inspect.signature(real_cls).bind(*args, **kwargs)
    except TypeError:
        return {}
    return dict(bound.arguments)


class Recorded:
    """An instance of a recorded SDK class: methods are checked, logged and answered."""

    def __init__(self, qual, real_cls, ref, init=None):
        self._qual, self._real, self._ref = qual, real_cls, ref
        self.init = init or {}

    def __getattr__(self, name):
        if name.startswith("_") or name == "init":
            raise AttributeError(name)
        real_attr = getattr(self._real, name, None)
        if real_attr is None:
            raise AttributeError(f"'{self._real.__name__}' object has no attribute '{name}'")
        if not callable(real_attr):
            return Dummy(name)

        def method(*args, **kwargs):
            bind(real_attr, (None,) + args, kwargs)
            log(f"{self._qual}.{name}", args, kwargs, self._ref)
            return respond(f"{self._qual}.{name}", args, kwargs, self)

        return method

    def __iter__(self):
        return iter(())


def recorded_class(qual, real_cls):
    class Meta(type):
        def __getattr__(cls, name):
            if name.startswith("_"):
                raise AttributeError(name)
            raw = inspect.getattr_static(real_cls, name, None)
            if not isinstance(raw, (staticmethod, classmethod)):
                raise AttributeError(f"type object '{real_cls.__name__}' has no attribute '{name}'")
            real_fn = getattr(real_cls, name)

            def static(*args, **kwargs):
                bind(real_fn, args, kwargs)
                log(f"{qual}.{name}", args, kwargs)
                if qual == "blockx.TaskBuilder" and name == "build":
                    return Recorded("blockx.Task", REAL["blockx.Task"], len(LOG) - 1)
                return respond(f"{qual}.{name}", args, kwargs)

            return static

    def __new__(cls, *args, **kwargs):
        bind(real_cls, args, kwargs)
        log(qual, args, kwargs, len(LOG))
        return Recorded(qual, real_cls, len(LOG) - 1, named_init(real_cls, args, kwargs))

    return Meta(real_cls.__name__, (), {"__new__": __new__, "__qualname__": real_cls.__qualname__})


def recorded_function(qual, real_fn):
    def fn(*args, **kwargs):
        bind(real_fn, args, kwargs)
        log(qual, args, kwargs)
        return respond(qual, args, kwargs)

    fn.__name__ = real_fn.__name__
    return fn


def install():
    import grpc

    def no_network(*args, **kwargs):
        raise RuntimeError("network is disabled in the eval sandbox")

    grpc.insecure_channel = grpc.secure_channel = no_network

    fakes = {}
    for modname in sorted(RECORDED, key=lambda m: m.count(".")):
        real = importlib.import_module(modname)
        fake = types.ModuleType(modname)
        fake.__dict__.update({k: v for k, v in vars(real).items() if k not in ("__spec__", "__loader__")})
        for name in RECORDED[modname]:
            obj = getattr(real, name, None)
            if obj is None:
                continue
            qual = f"{modname}.{name}"
            REAL[qual] = obj
            setattr(fake, name, recorded_class(qual, obj) if inspect.isclass(obj) else recorded_function(qual, obj))
        fakes[modname] = fake
    for modname, fake in fakes.items():
        if "." in modname:
            parent, child = modname.rsplit(".", 1)
            # `from chaintable import arguments` reads the parent's attribute, so point it at the fake.
            setattr(fakes.get(parent) or importlib.import_module(parent), child, fake)
        sys.modules[modname] = fake


def main(answer_path, config_path):
    CONFIG.update(json.load(open(config_path)))
    code = open(answer_path).read()
    install()
    status = {"ok": True}
    try:
        exec(compile(code, "answer.py", "exec"), {"__name__": "__main__"})
    except SystemExit:
        pass
    except BaseException as e:  # report every failure, including TypeError from a bad signature
        status = {"ok": False, "error": f"{type(e).__name__}: {e}"}
    print(LOG_MARK + json.dumps({"status": status, "log": LOG}))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
