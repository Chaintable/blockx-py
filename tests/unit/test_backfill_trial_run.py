"""The bundle backfill's trial-run guard (`abort_if_first_fails`, blockx/_backfill.py).

The same job with the same failure ran to completion and reported it one day, and raised
RuntimeError the next, only because the range had grown from 1 bundle to 5: the guard requires
`len(bundle_ids) > 1`. The code was `CALL_FAILED` -- the builder succeeded and the function ran
and raised on some rows -- which is not the config problem the guard looks for (missing function
/ unwritable target / wrong arguments), and which rows raise depends on data the next bundle
does not share.

So `CALL_FAILED` no longer aborts the run: it finishes and reports the failures in the summary.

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
    """Script the submissions: codes[bundle_id] is that bundle's failure code (None = success).

    Returns (codes, order); order records the bundles actually submitted, to assert "the rest were
    not submitted".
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
        # the bundle id lives on the call config only; the handler carries just its target.
        return _Task(call_config.bundle_id)

    class _Cfg:
        """A BundleCallConfigTemplate stand-in: for_bundle(n) yields a config carrying n."""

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


# ---------------------------------------------------------------- must not abort

def test_call_failed_on_the_first_bundle_does_not_abort(submitted, capsys):
    """The function ran and raised: not a config problem, so the run goes on and reports at the end."""
    codes, order, _cfg, _h = submitted
    codes.update({100: "CALL_FAILED"})

    summary = _run(submitted, range(100, 105))

    assert summary.failed == 1 and summary.succeeded == 4
    # the trial bundle is retried on the spot (DEFAULT_RETRY), so 100 shows up several times in order
    assert set(order) == {100, 101, 102, 103, 104}         # the rest were all submitted
    assert "not the config problem" in capsys.readouterr().out


def test_every_bundle_failing_still_reports_instead_of_raising(submitted):
    """Every bundle failing still ends in a full summary, not an exception."""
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


# ---------------------------------------------------------------- must still abort

def test_builder_failed_on_the_first_bundle_still_aborts(submitted):
    """A config failure still stops the run: the hundreds after it would hit the same wall."""
    codes, order, _cfg, _h = submitted
    codes.update({100: "BUILDER_FAILED"})

    with pytest.raises(RuntimeError) as excinfo:
        _run(submitted, range(100, 105))

    assert "the first bundle (100) failed: BUILDER_FAILED" in str(excinfo.value)
    assert set(order) == {100}                              # none of the rest was submitted


def test_abort_message_does_not_promise_a_flag_pipeline_backfill_lacks(submitted):
    """The message used to say "pass abort_if_first_fails=False", which pipe.backfill() does not
    take; it has to say where the switch actually is."""
    codes, order, _cfg, _h = submitted
    codes.update({100: "BUILDER_FAILED"})

    with pytest.raises(RuntimeError) as excinfo:
        _run(submitted, range(100, 105))

    msg = str(excinfo.value)
    assert "backfill_block_bundles(..., abort_if_first_fails=False)" in msg
    assert "Pipeline.backfill always runs it" in msg


def test_a_later_bundle_failing_never_aborts(submitted):
    """The guard only looks at the first result; later failures are always collected."""
    codes, order, _cfg, _h = submitted
    codes.update({102: "BUILDER_FAILED"})

    summary = _run(submitted, range(100, 105))

    assert summary.failed == 1 and summary.succeeded == 4


def test_single_bundle_range_is_unaffected(submitted):
    """With a single bundle the guard never applies (len > 1); unchanged."""
    codes, order, _cfg, _h = submitted
    codes.update({100: "BUILDER_FAILED"})

    summary = _run(submitted, [100])

    assert summary.failed == 1


# ---------------------------------------------------------------- the block stage, same rule
# A range with no whole bundle in front of it -- or whose whole bundles moved to the block stage
# because their lake file is not exported yet -- has its trial run on the first block instead.

@pytest.fixture
def blocks(monkeypatch):
    """Script the block tasks: codes[height] is that block's failure code (None = success)."""
    from blockx import _block_backfill as bb

    codes = {}
    order = []

    class _Task:
        def __init__(self, height):
            self.height = height

        async def submit_async(self, timeout=None, gate=None):
            order.append(self.height)
            code = codes.get(self.height)
            return _Result(code is None, code or "")

    async def _no_sleep(seconds):
        pass

    monkeypatch.setattr(bb, "_build_task", lambda t, *a: _Task(t["height"]))
    monkeypatch.setattr(bb.asyncio, "sleep", _no_sleep)
    triples = [{"id": f"0x{h:x}", "height": h, "timestamp": "2026-12-16T00:00:00Z"}
               for h in (100, 101, 102)]
    return bb, codes, order, triples


def test_call_failed_on_the_first_block_does_not_abort(blocks, capsys):
    bb, codes, order, triples = blocks
    codes[100] = "CALL_FAILED"

    done, failures, _w = bb.run_blocks(triples, [], lambda t: None, retry=0, fail_fast=False,
                                       abort_if_first_fails=True)

    assert order.count(101) == 1 and order.count(102) == 1
    assert done == 2 and [f[:2] for f in failures] == [(100, "CALL_FAILED")]
    assert "failed with CALL_FAILED" in capsys.readouterr().out


def test_a_config_failure_on_the_first_block_still_aborts(blocks):
    bb, codes, order, triples = blocks
    codes[100] = "PLUGIN_FAILED"

    with pytest.raises(bb.BlockBackfillError):
        bb.run_blocks(triples, [], lambda t: None, retry=0, fail_fast=False,
                      abort_if_first_fails=True)
    assert 101 not in order and 102 not in order
