"""bundle 回填的「试跑」保护（`abort_if_first_fails`，blockx/_backfill.py）。

起因：同一个作业、同一种失败，昨天跑完并在末尾报告失败，今天直接抛 RuntimeError 退出。差别只是
范围从 1 个 bundle 涨到 5 个——保护的触发条件带 `len(bundle_ids) > 1`，1 个 bundle 时结构上就
不生效。而失败码是 `CALL_FAILED`：builder 阶段成功、函数跑起来了、在某些行上抛异常，按这个保护
自己的定义（函数缺失 / 目标表不可写 / 参数不对）根本不是配置问题，而且哪些行会炸跟数据走，每个
bundle 装的数据都不一样，拿第一个当代表不成立。

结论：`CALL_FAILED` 不再中止整轮；回填失败就正常跑完、末尾汇总通知用户，而不是报错退出。

跑法：`pytest test/test_backfill_trial_run.py`。test/ 在 .gitignore 里，不进 git。
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _backfill as B


class _Result:
    def __init__(self, success, code=""):
        self.task_result = type("TR", (), {"success": success, "failure_code": code})()
        self.handler_result = {"written_rows": 3} if success else None


@pytest.fixture
def submitted(monkeypatch):
    """把提交换成脚本化的桩：codes[bundle_id] 决定那个 bundle 的失败码（None = 成功）。

    返回 (codes, order)，order 记录实际被提交过的 bundle，用来断言"剩下的没提交"。
    """
    codes = {}
    order = []

    class _Task:
        def __init__(self, bundle_id):
            self.bundle_id = bundle_id

        async def submit_async(self, timeout=None, gate=None):
            order.append(self.bundle_id)
            code = codes.get(self.bundle_id)
            return _Result(code is None, code or "")

    def _build(call_config=None, handler=None):
        # 七期之后 bundle id 只在 call config 上；handler 只有 target。
        return _Task(call_config.bundle_id)

    class _Cfg:
        """BundleCallConfigTemplate 的桩：for_bundle(n) 产出带 n 的 config。"""

        def __init__(self, bundle_id=None):
            self.bundle_id = bundle_id

        def for_bundle(self, n):
            return _Cfg(n)

    class _Handler:
        def __init__(self):
            self.target = "demo.out"

        def to_proto_type(self):
            return "BlockTableWriteHandler"

    monkeypatch.setattr(B.TaskBuilder, "build", staticmethod(_build))
    monkeypatch.setattr(B, "_check_handler", lambda h: None)
    monkeypatch.setattr(B, "_check_concurrency", lambda c: 4)
    return codes, order, _Cfg(), _Handler()


def _run(submitted, ids, **kw):
    codes, order, cfg, handler = submitted
    return B.run_bundle_ids(ids, cfg, handler, abort_if_first_fails=True, **kw)


# ---------------------------------------------------------------- 不该中止的

def test_call_failed_on_the_first_bundle_does_not_abort(submitted, capsys):
    """本次修复的核心：函数跑起来了才炸，不是配置问题 -> 整轮照跑，末尾汇总。"""
    codes, order, _cfg, _h = submitted
    codes.update({100: "CALL_FAILED"})

    summary = _run(submitted, range(100, 105))

    assert summary.failed == 1 and summary.succeeded == 4
    # 试跑那个 bundle 会就地重试（DEFAULT_RETRY），所以 order 里 100 出现多次，看去重后的集合
    assert set(order) == {100, 101, 102, 103, 104}         # 剩下的都提交了
    assert "not the config problem" in capsys.readouterr().out


def test_every_bundle_failing_still_reports_instead_of_raising(submitted):
    """就是本次线上的形状：整段都失败，但要给出完整汇总而不是抛异常退出。"""
    codes, order, _cfg, _h = submitted
    codes.update({n: "CALL_FAILED" for n in range(100, 105)})

    summary = _run(submitted, range(100, 105))

    assert summary.failed == 5 and summary.succeeded == 0
    assert summary.failed_bundles == [100, 101, 102, 103, 104]
    assert dict(summary.failure_codes) == {"CALL_FAILED": 5}


def test_the_note_is_printed_once_not_per_failure(submitted, capsys):
    codes, order, _cfg, _h = submitted
    codes.update({n: "CALL_FAILED" for n in range(100, 105)})

    _run(submitted, range(100, 105))

    assert capsys.readouterr().out.count("not the config problem") == 1


# ---------------------------------------------------------------- 仍该中止的

def test_builder_failed_on_the_first_bundle_still_aborts(submitted):
    """配置类失败照旧拦住：后面几百个会撞同一堵墙，提交出去纯属浪费。"""
    codes, order, _cfg, _h = submitted
    codes.update({100: "BUILDER_FAILED"})

    with pytest.raises(RuntimeError) as excinfo:
        _run(submitted, range(100, 105))

    assert "the first bundle (100) failed: BUILDER_FAILED" in str(excinfo.value)
    assert set(order) == {100}                              # 剩下的一个都没提交


def test_abort_message_does_not_promise_a_flag_pipeline_backfill_lacks(submitted):
    """回归：原文写着 pass abort_if_first_fails=False，但 pipe.backfill() 没有这个参数，
    用户照着做不到。现在要说清楚这个开关在哪。"""
    codes, order, _cfg, _h = submitted
    codes.update({100: "BUILDER_FAILED"})

    with pytest.raises(RuntimeError) as excinfo:
        _run(submitted, range(100, 105))

    msg = str(excinfo.value)
    assert "backfill_block_bundles(..., abort_if_first_fails=False)" in msg
    assert "Pipeline.backfill always runs it" in msg


def test_a_later_bundle_failing_never_aborts(submitted):
    """保护只看第一条结果——后面的失败一律收集。"""
    codes, order, _cfg, _h = submitted
    codes.update({102: "BUILDER_FAILED"})

    summary = _run(submitted, range(100, 105))

    assert summary.failed == 1 and summary.succeeded == 4


def test_single_bundle_range_is_unaffected(submitted):
    """1 个 bundle 时保护本来就不生效（len > 1），这条行为不变。"""
    codes, order, _cfg, _h = submitted
    codes.update({100: "BUILDER_FAILED"})

    summary = _run(submitted, [100])

    assert summary.failed == 1
