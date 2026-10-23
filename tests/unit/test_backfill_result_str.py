"""`BackfillResult.__str__` must read `target_table`, the field it actually has.

It used `self.target` -- the attribute of `Pipeline`, defined right after it -- so printing the
summary at the end of every real `pipe.backfill()` raised `AttributeError: 'BackfillResult'
object has no attribute 'target'`, and the user never saw the summary.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx._pipeline import BackfillResult


def _result(**overrides):
    kwargs = dict(start=1, end=10, target_table="demo.out", wall_seconds=1.0)
    kwargs.update(overrides)
    return BackfillResult(**kwargs)


def test_str_does_not_raise_and_names_the_target_table():
    s = str(_result())
    assert "demo.out" in s


def test_str_falls_back_when_target_table_is_unset():
    s = str(_result(target_table=None))
    assert "the target table" in s
