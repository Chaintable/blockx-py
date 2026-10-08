"""`BackfillResult.__str__` 崩溃：`self.target` 打错，字段其实叫 `target_table`。

起因：生产报错，`pipe.backfill()` 跑完打印汇总时抛 `AttributeError: 'BackfillResult' object has
no attribute 'target'`——每次真正跑完 backfill 都会炸在这一行，用户反而看不到本该有的汇总。

根因：`BackfillResult`（_pipeline.py）的 dataclass 字段叫 `target_table`；紧接着定义的另一个类
`Pipeline` 才有 `self.target`。`__str__` 里误写成了 `self.target`，是两个类之间的抄错。

跑法：`pytest test/test_backfill_result_str.py`。test/ 在 .gitignore 里，不进 git。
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
