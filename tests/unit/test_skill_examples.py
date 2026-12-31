"""skills/chaintable-sdk/SKILL.md: every example must match the SDK it describes.

AI assistants copy these examples, so a renamed class, method or keyword here turns straight into
broken user code. Each Python block is parsed and every SDK name it uses is looked up: imports,
keywords of SDK calls, and methods called on SDK objects the block constructs. Function examples
(`def _(`) must also avoid what Function code cannot use. Packages that are not installed here
(leafage, chaintable) are skipped; blockdb and blockx are always checked.
"""
import ast
import importlib
import inspect
import re
from pathlib import Path

import pytest

SKILL = Path(__file__).resolve().parents[2] / "skills" / "chaintable-sdk" / "SKILL.md"
SDK_PACKAGES = ("blockdb", "blockx", "leafage", "chaintable")
REQUIRED = ("blockdb", "blockx")
FUNCTION_FORBIDDEN = {"get_block_rows", "scan", "scan_iter", "write", "batch_write", "delete", "listen",
                      "listen_events", "Pipeline", "TaskBuilder", "Subscribe"}


def examples():
    text = SKILL.read_text()
    for m in re.finditer(r"```python\n(.*?)```", text, re.S):
        yield pytest.param(m.group(1), id=f"SKILL.md:{text[: m.start()].count(chr(10)) + 1}")


def load(module):
    """The module, or None when its package is optional and not installed."""
    try:
        return importlib.import_module(module)
    except ImportError:
        if module.split(".")[0] in REQUIRED:
            raise
        return None


class Checker(ast.NodeVisitor):
    def __init__(self):
        self.problems = []
        self.names = {}  # local name -> SDK module, class or function
        self.objects = {}  # local variable -> SDK class it holds

    def report(self, node, msg):
        self.problems.append(f"line {node.lineno}: {msg}")

    def visit_ImportFrom(self, node):
        if (node.module or "").split(".")[0] not in SDK_PACKAGES:
            return
        try:
            module = load(node.module)
        except ImportError:
            self.report(node, f"module {node.module} does not exist")
            return
        if module is None:
            return
        for alias in node.names:
            try:
                self.names[alias.asname or alias.name] = getattr(module, alias.name)
            except AttributeError:
                try:
                    self.names[alias.asname or alias.name] = importlib.import_module(f"{node.module}.{alias.name}")
                except ImportError:
                    self.report(node, f"{node.module} has no {alias.name}")

    def resolve(self, node):
        if isinstance(node, ast.Name):
            return self.names.get(node.id)
        if isinstance(node, ast.Attribute):
            base = self.resolve(node.value)
            if inspect.ismodule(base):
                if not hasattr(base, node.attr):
                    self.report(node, f"{base.__name__} has no {node.attr}")
                    return None
                return getattr(base, node.attr)
        return None

    def check_keywords(self, call, target, label):
        try:
            params = inspect.signature(target).parameters.values()
        except (TypeError, ValueError):
            return
        if any(p.kind == p.VAR_KEYWORD for p in params):
            return
        names = {p.name for p in params}
        for kw in call.keywords:
            if kw.arg and kw.arg not in names:
                self.report(call, f"{label}() has no parameter {kw.arg!r}")

    def visit_Assign(self, node):
        self.generic_visit(node)
        value = node.value
        cls = self.resolve(value.func) if isinstance(value, ast.Call) else None
        for target in node.targets:
            if isinstance(target, ast.Name):
                if inspect.isclass(cls):
                    self.objects[target.id] = cls
                else:
                    self.objects.pop(target.id, None)

    def visit_Call(self, node):
        target = self.resolve(node.func)
        if callable(target):
            self.check_keywords(node, target, getattr(target, "__qualname__", str(target)))
        if isinstance(node.func, ast.Attribute):
            owner = node.func.value
            cls = self.objects.get(owner.id) if isinstance(owner, ast.Name) else None
            if cls is None and isinstance(owner, ast.Call):
                made = self.resolve(owner.func)
                cls = made if inspect.isclass(made) else None
            if cls is not None:
                if not hasattr(cls, node.func.attr):
                    self.report(node, f"{cls.__name__} has no method {node.func.attr}()")
                else:
                    self.check_keywords(node, getattr(cls, node.func.attr), f"{cls.__name__}.{node.func.attr}")
        self.generic_visit(node)


@pytest.mark.parametrize("code", list(examples()))
def test_example_matches_the_sdk(code):
    tree = ast.parse(code)
    checker = Checker()
    checker.visit(tree)
    if code.startswith("def _("):
        for node in ast.walk(tree):
            name = node.attr if isinstance(node, ast.Attribute) else getattr(node, "id", None)
            if name in FUNCTION_FORBIDDEN:
                checker.report(node, f"{name} is not available in Function code")
    assert not checker.problems, "\n".join(checker.problems)


def test_the_checker_catches_drift():
    bad = (
        "from blockdb import BlockTable\n"
        "from blockx import Pipeline, function\n"
        "p = Pipeline(sources=[], target='a.b.eth', trigger=None)\n"
        "p.backfill(1, 2, chunk=5)\n"
        "p.run()\n"
        "function.call_all([])\n"
    )
    checker = Checker()
    checker.visit(ast.parse(bad))
    assert [p.split(": ", 1)[1] for p in checker.problems] == [
        "blockdb has no BlockTable",
        "Pipeline() has no parameter 'trigger'",
        "Pipeline.backfill() has no parameter 'chunk'",
        "Pipeline has no method run()",
        "blockx.function has no call_all",
    ]


def test_skill_has_examples():
    assert len(list(examples())) >= 5
