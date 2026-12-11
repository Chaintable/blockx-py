"""BlockTableWriteHandler write modes: direct / if_changed / verify_only.

Only bundle tasks honour a mode. A worker that does not know the field ignores it and writes, so
the SDK keeps the default handler's wire unchanged, refuses a mode on a block task before sending
it, and refuses to report a comparison the worker never made.
"""

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import (
    BlockCallConfig,
    BlockTableWriteHandler,
    BundleCallConfig,
    DirectCallConfig,
    NormalTableWriteHandler,
    TaskBuilder,
)
from blockx import _task as T
from blockx._failure_codes import meaning
from blockx._grpc_client.blockx import task  # noqa: F401  -- injects the pb2 path

import blockx_pb2


def wire(handler):
    return json.loads(handler.to_proto_config())


# ---------------------------------------------------------------- wire

@pytest.mark.parametrize("mode", [None, "", "direct"])
def test_direct_leaves_the_wire_unchanged(mode):
    assert wire(BlockTableWriteHandler(target="t", debug=False, mode=mode)) == {"target": "t"}


@pytest.mark.parametrize("mode", ["if_changed", "verify_only"])
def test_other_modes_go_on_the_wire(mode):
    assert wire(BlockTableWriteHandler(target="t", debug=False, mode=mode)) == {
        "target": "t", "mode": mode}


def test_mode_and_debug_travel_together():
    assert wire(BlockTableWriteHandler(target="t", debug=True, mode="if_changed")) == {
        "target": "t", "mode": "if_changed", "debug": True}


@pytest.mark.parametrize("mode", ["overwrite", "diff_overwrite", "IF_CHANGED", 1])
def test_an_unknown_mode_is_rejected_at_construction(mode):
    with pytest.raises(ValueError, match="mode must be one of"):
        BlockTableWriteHandler(target="t", mode=mode)


# ---------------------------------------------------------------- pairing check

@pytest.mark.parametrize("mode", ["if_changed", "verify_only"])
def test_a_mode_on_a_block_task_is_rejected_before_sending(mode):
    with pytest.raises(ValueError, match="only works on bundle tasks"):
        T._check_handler_cluster(BlockTableWriteHandler(target="t", mode=mode), "block",
                                 BlockCallConfig(block_id="0x1"))


@pytest.mark.parametrize("mode", [None, "if_changed", "verify_only"])
def test_any_mode_passes_on_a_bundle_task(mode):
    T._check_handler_cluster(BlockTableWriteHandler(target="t", mode=mode), "bundle",
                             BundleCallConfig(bundle_id=1))


def test_direct_still_passes_on_a_block_task():
    T._check_handler_cluster(BlockTableWriteHandler(target="t"), "block",
                             BlockCallConfig(block_id="0x1"))


def test_the_missing_anchor_is_still_reported_first():
    with pytest.raises(ValueError, match="no anchor"):
        T._check_handler_cluster(BlockTableWriteHandler(target="t", mode="verify_only"), "block",
                                 DirectCallConfig(func_id="f"))


# ---------------------------------------------------------------- result check

def response(success=True, handler_result=None, code=""):
    resp = blockx_pb2.GetTaskResultResponse(task_id="t1", state="DONE")
    resp.result.success = success
    resp.result.execute_result.failure_code = code
    if handler_result is not None:
        plugin = resp.result.execute_result.plugin_results.add()
        plugin.plugin_name = "BlockTableWriteHandler"
        plugin.success = success
        plugin.result = json.dumps(handler_result).encode()
    return blockx_pb2.GetTaskResultResponse.FromString(resp.SerializeToString())


@pytest.fixture
def worker(monkeypatch):
    """worker["resp"] is what the worker answers to every submission."""
    state = {}
    monkeypatch.setattr(T._client, "submit_and_wait", lambda dto, **k: state["resp"])

    async def submit_async(dto, **k):
        return state["resp"]

    monkeypatch.setattr(T._client, "submit_and_wait_async", submit_async)
    return state


def bundle_task(mode, debug=False):
    return TaskBuilder.build(BundleCallConfig(bundle_id=7),
                             BlockTableWriteHandler(target="t", debug=debug, mode=mode))


@pytest.mark.parametrize("matched", [True, False])
def test_is_matched_comes_through(worker, matched):
    worker["resp"] = response(handler_result={"is_matched": matched})
    result = bundle_task("verify_only").submit()
    assert result.task_result.success
    assert result.handler_result == {"is_matched": matched}


def test_a_written_bundle_keeps_its_write_info(worker):
    worker["resp"] = response(handler_result={"is_matched": False, "written_rows": 3,
                                              "job_id": "j"})
    result = bundle_task("if_changed").submit()
    assert result.task_result.success and result.handler_result["written_rows"] == 3


@pytest.mark.parametrize("mode", ["if_changed", "verify_only"])
def test_a_success_without_is_matched_is_a_failure(worker, mode):
    """An old worker ignored the mode and wrote; that must not read as a comparison."""
    worker["resp"] = response(handler_result={"written_rows": 3, "job_id": "j"})
    result = bundle_task(mode).submit()
    assert not result.task_result.success
    assert result.task_result.failure_code == T.WRITE_MODE_UNSUPPORTED
    assert result.error.startswith("WRITE_MODE_UNSUPPORTED: ")
    assert result.handler_result == {"written_rows": 3, "job_id": "j"}
    assert meaning(T.WRITE_MODE_UNSUPPORTED).startswith("the worker does not support write modes")


def test_the_async_path_runs_the_same_check(worker):
    worker["resp"] = response(handler_result={"written_rows": 3})
    result = asyncio.run(bundle_task("verify_only").submit_async())
    assert result.task_result.failure_code == T.WRITE_MODE_UNSUPPORTED


def test_direct_never_needs_is_matched(worker):
    worker["resp"] = response(handler_result={"written_rows": 3})
    assert bundle_task(None).submit().task_result.success


def test_debug_runs_are_not_checked(worker):
    """Debug never writes, so a missing is_matched cannot hide a write."""
    worker["resp"] = response(handler_result={"written_rows": 3})
    assert bundle_task("verify_only", debug=True).submit().task_result.success


def test_a_real_failure_keeps_its_own_code(worker):
    worker["resp"] = response(success=False, code="CALL_FAILED")
    result = bundle_task("if_changed").submit()
    assert result.task_result.failure_code == "CALL_FAILED"


def test_other_handlers_are_never_checked(worker):
    worker["resp"] = response(handler_result={"written_rows": 3})
    task_ = TaskBuilder.build(BundleCallConfig(bundle_id=7), NormalTableWriteHandler(target="t"))
    assert task_.submit().task_result.success


# ---------------------------------------------------------------- failure meanings

# Messages as the bundle worker words them (blocktablewrite/bundle compare.go / stream.go).
@pytest.mark.parametrize("message, starts", [
    ('mode if_changed cannot compare demo.out (cause: table demo.out has type "time"; comparing '
     'modes need an event or state table)', "this table cannot be compared"),
    ("hash bundle 7 rows of demo.out (cause: bundle digest row 3: id: unsafe id)",
     "hashing this bundle's rows"),
    ("submit bundle write to demo.out failed (cause: bundle digest row 0: comparing modes need an "
     "explicit block_id string to stamp the row from)", "hashing this bundle's rows"),
    ("get bundle digest of demo.out bundle 7 (cause: rpc error: code = Unavailable)",
     "reading what BlockDB holds for this bundle"),
    ("read blocks 6001..7000 of chain.block.eth (cause: rpc error: code = Unavailable)",
     "reading what BlockDB holds for this bundle"),
])
def test_comparison_failures_get_their_own_meaning(message, starts):
    assert meaning("PLUGIN_FAILED", message).startswith(starts)


def test_other_plugin_failures_keep_the_plain_meaning():
    assert meaning("PLUGIN_FAILED", "column x not found").startswith(
        "writing your function's output to the target table failed")
    assert meaning("PLUGIN_FAILED").startswith("writing your function's output")
