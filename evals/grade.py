"""Judge one answer to one task.

    python grade.py <task_id> <answer.py>

Static checks for every task: the code parses, and a Function uses nothing that is unavailable
inside a Function. Function tasks then run on the Function debug engine through the chaintable CLI
with a real chain row, and the return value must equal the expected record. Notebook tasks run in
sandbox.py, where SDK calls are checked against the real signatures and recorded instead of sent,
and the task's check judges the recorded calls.
"""
import ast
import importlib
import inspect
import json
import os
import shutil
import subprocess
import sys
import tempfile
from decimal import Decimal, InvalidOperation
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from sandbox import LOG_MARK  # noqa: E402
from tasks import BY_ID  # noqa: E402

# Interfaces a Function cannot use, with the reason shown in the grade.
FUNCTION_FORBIDDEN_METHODS = {
    "get_block_rows": "get_block_rows() is rejected in Functions",
    "scan": "scan() is Notebook only",
    "scan_iter": "scan_iter() is Notebook only",
    "write": "Functions cannot write tables; return the records",
    "batch_write": "Functions cannot write tables; return the records",
    "delete": "Functions cannot write tables",
    "listen": "Functions cannot subscribe",
    "listen_events": "Functions cannot subscribe",
}
FUNCTION_FORBIDDEN_NAMES = {
    "Pipeline": "Pipelines run from Notebooks",
    "TaskBuilder": "tasks are submitted from Notebooks",
    "Subscribe": "Functions cannot subscribe",
    "backfill_block_bundles": "backfills run from Notebooks",
}
PIPELINE_FORBIDDEN_METHODS = {"call_many": "call_many() only works in synchronously called Functions, not in a Pipeline"}


def find_chaintable():
    return shutil.which("chaintable") or str(Path.home() / ".local/bin/chaintable")


# ---------------------------------------------------------------- static checks

def call_name(node):
    f = node.func
    return f.attr if isinstance(f, ast.Attribute) else getattr(f, "id", None)


def passes_block(node):
    """Whether a constructor call passes a block (second positional argument or block_id=)."""
    return len(node.args) >= 2 or any(k.arg in ("block_id", "block") for k in node.keywords)


def function_findings(tree, task):
    out = []
    if not any(isinstance(n, ast.FunctionDef) and n.name == "_" for n in tree.body):
        out.append("no top-level `def _(...)` entry point")
    in_pipeline = task.get("pipeline", True)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            attr = node.func.attr
            if attr in FUNCTION_FORBIDDEN_METHODS:
                out.append(f"line {node.lineno}: {FUNCTION_FORBIDDEN_METHODS[attr]}")
            # Only blockx's function.call_many is limited; leafage's EVM.call_many is a contract multicall.
            if in_pipeline and attr in PIPELINE_FORBIDDEN_METHODS and ast.unparse(node.func.value).endswith("function"):
                out.append(f"line {node.lineno}: {PIPELINE_FORBIDDEN_METHODS[attr]}")
        if isinstance(node, (ast.ImportFrom, ast.Import)):
            for alias in node.names:
                if alias.name in FUNCTION_FORBIDDEN_NAMES:
                    out.append(f"line {node.lineno}: {FUNCTION_FORBIDDEN_NAMES[alias.name]}")
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]
    for cls in task.get("require_block_reads", []):
        made = [n for n in calls if call_name(n) == cls]
        if not made:
            out.append(f"never constructs {cls}(...)")
        elif not all(passes_block(n) for n in made):
            out.append(f"{cls}(...) without the event's block_id reads the latest data, not the event's block")
    return out


# ---------------------------------------------------------------- function tasks

def same(got, want):
    if isinstance(want, dict):
        return isinstance(got, dict) and got.keys() == want.keys() and all(same(got[k], want[k]) for k in want)
    if isinstance(want, list):
        return isinstance(got, list) and len(got) == len(want) and all(same(g, w) for g, w in zip(got, want))
    if isinstance(want, bool) or want is None or isinstance(got, bool):
        return got == want
    if isinstance(want, (int, float, str)) and isinstance(got, (int, float, str)):
        try:
            g, w = Decimal(str(got)), Decimal(str(want))
        except InvalidOperation:
            return got == want
        if g == w:
            return True
        return (isinstance(got, float) or isinstance(want, float)) and abs(g - w) <= abs(w) * Decimal("1e-9")
    return got == want


def diff(got, want):
    if not isinstance(got, dict):
        return [f"returned {json.dumps(got)[:300]}, want a record"]
    out = []
    missing, extra = want.keys() - got.keys(), got.keys() - want.keys()
    if missing:
        out.append(f"missing fields {sorted(missing)}")
    if extra:
        out.append(f"unexpected fields {sorted(extra)}")
    for k in sorted(want.keys() & got.keys()):
        if not same(got[k], want[k]):
            out.append(f"{k} = {json.dumps(got[k])}, want {json.dumps(want[k])}")
    return out


def run_function(code, task, chaintable):
    body = {
        "code": code, "language": "python", "func_name": "_",
        "parameters": [{"name": a["name"], "type": a["type"]} for a in task["inputs"]],
        "arguments": [{"name": a["name"], "value": a["value"]} for a in task["inputs"]],
    }
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(body, f)
    try:
        p = subprocess.run([chaintable, "api", "POST", "/v1/function/debug", "--body", "@" + f.name],
                           capture_output=True, text=True, timeout=120)
    finally:
        os.unlink(f.name)
    if p.returncode != 0:
        return None, [f"debug engine call failed: {p.stderr.strip().splitlines()[-1:] or p.returncode}"]
    data = json.loads(p.stdout)
    data = data.get("data", data)
    if data.get("status") != "succeeded":
        out = data.get("output") or {}
        stack = out.get("error_stack") or json.dumps(out.get("failure")) or ""
        detail = "\n".join(stack.strip().splitlines()[-4:])
        return data.get("return_value"), [f"Function {data.get('status')}: {detail}"]
    return data.get("return_value"), []


# ---------------------------------------------------------------- notebook tasks

def real_target(call):
    """The real SDK callable a recorded call stands for, and whether it takes self."""
    parts = call.split(".")
    for i in range(len(parts) - 1, 0, -1):
        try:
            obj = importlib.import_module(".".join(parts[:i]))
        except ImportError:
            continue
        owner = None
        for name in parts[i:]:
            owner, obj = obj, getattr(obj, name)
        takes_self = inspect.isclass(owner) and not isinstance(
            inspect.getattr_static(owner, parts[-1]), (staticmethod, classmethod))
        return obj, takes_self
    raise LookupError(call)


def named_args(entry):
    """A recorded call's arguments by parameter name, defaults filled in."""
    try:
        target, takes_self = real_target(entry["call"])
        args = ([None] if takes_self else []) + list(entry["args"])
        bound = inspect.signature(target).bind(*args, **entry["kwargs"])
        bound.apply_defaults()
        out = dict(bound.arguments)
        out.pop("self", None)
        for name, p in inspect.signature(target).parameters.items():
            if p.kind == p.VAR_KEYWORD:
                out.update(out.pop(name, {}))
        return out
    except (LookupError, TypeError, ValueError):
        return dict(entry["kwargs"])


def run_notebook(answer_path, task, python):
    with tempfile.TemporaryDirectory() as home:
        cfg = Path(home) / "config.json"
        cfg.write_text(json.dumps(task.get("config", {})))
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CHAINTABLE_", "BLOCKX_", "BLOCKDB_"))}
        env["HOME"] = home
        env["LEAFAGE_ENDPOINT"] = "127.0.0.1:9"
        try:
            p = subprocess.run([python, "-I", str(HERE / "sandbox.py"), str(answer_path), str(cfg)],
                               capture_output=True, text=True, timeout=60, env=env, cwd=home)
        except subprocess.TimeoutExpired:
            return None, ["Notebook did not finish within 60 s in the sandbox (an endless loop?)"]
    line = next((ln for ln in p.stdout.splitlines() if ln.startswith(LOG_MARK)), None)
    if line is None:
        return None, [f"sandbox crashed: {p.stderr.strip()[-800:]}"]
    result = json.loads(line[len(LOG_MARK):])
    failures = [] if result["status"]["ok"] else [f"Notebook raised {result['status']['error']}"]
    return result["log"], failures


# ---------------------------------------------------------------- entry point

def grade(task_id, answer_path, *, python=sys.executable, chaintable=None, run_functions=True):
    """Judge one answer. run_functions=False skips the debug engine: Function answers get the static
    checks only, which is what CI can do without credentials."""
    task = BY_ID[task_id]
    answer_path = Path(answer_path).resolve()
    result = {"task": task_id, "passed": False, "static": [], "failures": []}
    if not answer_path.exists():
        result["failures"].append("no answer.py was written")
        return result
    code = answer_path.read_text()
    try:
        tree = ast.parse(code)
    except SyntaxError as e:
        result["failures"].append(f"syntax error line {e.lineno}: {e.msg}")
        return result
    if task["kind"] == "function":
        result["static"] = function_findings(tree, task)
        failures = []
        if run_functions:
            value, failures = run_function(code, task, chaintable or find_chaintable())
            result["output"] = value
            if not failures:
                failures = diff(value, task["expected"])
    else:
        log, failures = run_notebook(answer_path, task, python)
        result["output"] = log
        if log is not None and not failures:
            failures = task["check"](log, named_args)
    result["failures"] = failures
    result["passed"] = not failures and not result["static"]
    return result


if __name__ == "__main__":
    r = grade(sys.argv[1], sys.argv[2])
    print(json.dumps(r, indent=2, default=str))
    sys.exit(0 if r["passed"] else 1)
