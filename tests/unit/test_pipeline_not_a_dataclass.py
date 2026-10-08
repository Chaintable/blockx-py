"""`Pipeline` had a stray `@dataclass` decorator, copy-pasted from `BackfillResult` right above it
in _pipeline.py (blank line between the decorator and `class Pipeline:` is the tell).

`Pipeline` has no class-level annotated fields -- every attribute is set by hand in its own
`__init__` -- so `@dataclass` found zero fields to work with and silently generated wrong
`__repr__`/`__eq__`/`__hash__` on top of it:

  - `repr(pipe)` always printed `Pipeline()`, no matter what sources/target were set.
  - `pipe1 == pipe2` was always True for any two Pipeline instances (empty-tuple field
    comparison), regardless of their actual configuration.
  - `hash(pipe)` raised `TypeError: unhashable type` (eq=True + frozen=False makes dataclass
    set __hash__ to None), so a Pipeline could not go in a set or be used as a dict key.

Nothing in this SDK relies on any of that today, but a caller reasonably could -- the fix is to
just remove the decorator; Pipeline was never meant to have dataclass semantics.

跑法：`pytest test/test_pipeline_not_a_dataclass.py`。test/ 在 .gitignore 里，不进 git。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx._pipeline import Pipeline

SRC = "chain.trace.op"


def _pipe(target="t1"):
    return Pipeline(sources=[{"table_id": SRC, "func_id": "f"}], target=target)


def test_pipeline_is_hashable():
    hash(_pipe())  # must not raise


def test_pipeline_equality_is_identity_not_a_dataclass_field_tuple():
    p1, p2 = _pipe("t1"), _pipe("t2")
    assert p1 != p2
    assert p1 == p1


def test_pipeline_repr_is_not_the_dataclass_default():
    assert repr(_pipe()) != "Pipeline()"
