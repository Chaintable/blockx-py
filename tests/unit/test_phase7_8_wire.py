"""The call config / handler wire contract, and the Pipeline signature built on it.

The contract is the Go struct tags of blockx PR #593, pinned field by field: the rename was a
hard cut, so a field name the worker does not read means a whole batch of tasks run for nothing.

"""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import (
    ROW,
    BlockCallConfig,
    BlockTableWriteHandler,
    BundleCallConfig,
    BundleCallConfigTemplate,
    DirectCallConfig,
    NormalTableWriteHandler,
    Pipeline,
    ReturnValueHandler,
    TimeTableWriteHandler,
)
from blockx._task import _check_handler_cluster, _route_cluster

SRC = "chain.trace.op"


def wire(obj):
    return json.loads(obj.to_proto_config().decode())


# ---------------------------------------------------------------- type names

@pytest.mark.parametrize("obj,name", [
    (BlockCallConfig(block_id="0x1"), "BlockCallConfig"),
    (BundleCallConfig(bundle_id=1), "BundleCallConfig"),
    (DirectCallConfig(func_id="f"), "DirectCallConfig"),
    (BlockTableWriteHandler(target="t"), "BlockTableWriteHandler"),
    (NormalTableWriteHandler(target="t"), "NormalTableWriteHandler"),
    (TimeTableWriteHandler(target="t"), "TimeTableWriteHandler"),
    (ReturnValueHandler(), "ReturnValueHandler"),
])
def test_proto_type_names(obj, name):
    assert obj.to_proto_type() == name


# ---------------------------------------------------------------- call config payloads

def test_block_call_config_payload():
    c = BlockCallConfig(block_id="0xabc", sources=[
        {"table_id": SRC, "func_id": "demo.f", "args_tmpl": ["op", ROW]},
    ])
    assert wire(c) == {
        "blockId": "0xabc",
        "sources": [{
            "table_id": SRC,
            "func_id": "demo.f",
            "args_tmpl": ["op", "${%s}" % SRC],
        }],
    }


def test_bundle_call_config_payload():
    c = BundleCallConfig(bundle_id=7, sources=[{"table_id": SRC, "func_id": "demo.f"}])
    assert wire(c) == {"bundleId": 7, "sources": [{"table_id": SRC, "func_id": "demo.f"}]}


def test_direct_call_config_keeps_the_server_payload_keys():
    """The type was renamed; the payload keys were not (function / callList). The server's
    optional `code` key is never sent, not even as an empty placeholder."""
    c = DirectCallConfig(func_id="demo.add", args_list=[[1, 2], [3, 4]])
    assert wire(c) == {
        "function": "demo.add",
        "callList": [[1, 2], [3, 4]],
    }


def test_block_call_config_rejects_anything_but_a_string():
    """The old Block object (.id/.height/.timestamp) this used to silently pull .id off of is
    gone. A caller that still hands over an object or a {id, height, timestamp} dict -- the
    exact shape _block_backfill.py's `triple` is -- must fail loudly here, not encode the
    whole thing into blockId and let the server reject it three layers away."""
    class Blk:
        id = "0xdead"
    with pytest.raises(TypeError, match="block_id"):
        BlockCallConfig(block_id=Blk())
    with pytest.raises(TypeError, match="block_id"):
        BlockCallConfig(block_id={"id": "0xdead", "height": 1, "timestamp": "2026-01-01T00:00:00Z"})


def test_table_objects_contribute_their_name():
    class T:
        name = SRC
    c = BlockCallConfig(block_id="0x1", sources=[{"table_id": T(), "func_id": "f"}])
    assert wire(c)["sources"][0]["table_id"] == SRC


def test_ROW_expands_to_the_source_table():
    c = BlockCallConfig(block_id="0x1", sources=[
        {"table_id": SRC, "func_id": "f", "args_tmpl": [ROW]}])
    assert wire(c)["sources"][0]["args_tmpl"] == ["${%s}" % SRC]


def test_the_hand_written_placeholder_still_works():
    c = BlockCallConfig(block_id="0x1", sources=[
        {"table_id": SRC, "func_id": "f", "args_tmpl": ["${%s}" % SRC]}])
    assert wire(c)["sources"][0]["args_tmpl"] == ["${%s}" % SRC]


def test_empty_args_tmpl_is_left_off_the_wire():
    c = BlockCallConfig(block_id="0x1", sources=[{"table_id": SRC, "func_id": "f"}])
    assert "args_tmpl" not in wire(c)["sources"][0]


def test_operator_is_serialised_not_double_encoded():
    class Op:
        def to_dict(self):
            return {"relations": [{"read": {}}]}

    c = BlockCallConfig(block_id="0x1", sources=[
        {"table_id": SRC, "func_id": "f", "operator": Op()}])
    assert wire(c)["sources"][0]["operator"] == {"relations": [{"read": {}}]}


def test_an_operator_json_string_is_parsed_back():
    c = BlockCallConfig(block_id="0x1", sources=[
        {"table_id": SRC, "func_id": "f", "operator": '{"relations": []}'}])
    assert wire(c)["sources"][0]["operator"] == {"relations": []}


# ---------------------------------------------------------------- registered functions only

def test_scan_sources_reject_a_callable():
    """The block / bundle builders take no inline code, so it is refused before submitting rather
    than after the task has run."""
    def fn(row):
        return row

    with pytest.raises(TypeError, match="registered"):
        BlockCallConfig(block_id="0x1", sources=[{"table_id": SRC, "func_id": fn}]).to_dict()


def test_scan_sources_need_a_func_id():
    with pytest.raises(ValueError, match="func_id"):
        BlockCallConfig(block_id="0x1", sources=[{"table_id": SRC}]).to_dict()


def test_scan_sources_need_a_table_id():
    with pytest.raises(ValueError, match="table_id"):
        BlockCallConfig(block_id="0x1", sources=[{"func_id": "f"}]).to_dict()


def test_direct_call_config_rejects_a_callable():
    """The server refuses inline code on DirectCallConfig too, so it is turned away before
    submitting, with the reason, instead of coming back as INVALID_ARGUMENT."""
    def _(a, b):
        return a + b

    c = DirectCallConfig(func_id=_, args_list=[[1, 2]])
    with pytest.raises(TypeError, match="registered.*Inline code is not accepted"):
        c.to_dict()


def test_submitting_a_callable_fails_before_any_rpc(monkeypatch):
    import blockx._task as task_mod

    def no_rpc(*args, **kwargs):
        raise AssertionError("a task carrying inline code reached the network")

    monkeypatch.setattr(task_mod._client, "submit_and_wait", no_rpc)
    task = task_mod.TaskBuilder.build(
        DirectCallConfig(func_id=lambda x: x, args_list=[[1]]), ReturnValueHandler())
    with pytest.raises(TypeError, match="registered"):
        task.submit(timeout=5)


def test_direct_call_config_needs_a_func_id():
    with pytest.raises(ValueError, match="func_id"):
        DirectCallConfig(args_list=[[1]]).to_dict()


def test_no_inline_function_object_is_exported():
    """`Function` only existed to carry source code into DirectCallConfig."""
    import blockx
    import blockx.function

    assert "Function" not in blockx.__all__
    assert not hasattr(blockx, "Function")
    assert not hasattr(blockx.function, "Function")


# ---------------------------------------------------------------- handlers carry no anchor

def test_handlers_carry_only_a_target():
    assert wire(BlockTableWriteHandler(target="demo.out")) == {"target": "demo.out"}
    assert wire(TimeTableWriteHandler(target="demo.px")) == {"target": "demo.px"}
    assert wire(NormalTableWriteHandler(target="demo.rows")) == {"target": "demo.rows"}


def test_block_table_write_handler_has_no_anchor_argument():
    """The anchor lives on the call config only, so the two cannot disagree."""
    with pytest.raises(TypeError):
        BlockTableWriteHandler(target="t", block_id="0x1")
    with pytest.raises(TypeError):
        BlockTableWriteHandler(target="t", bundle_id=1)


def test_normal_table_write_handler_keeps_condition():
    got = wire(NormalTableWriteHandler(target="t", condition=("balance", "if_larger")))
    assert got == {"target": "t", "condition": {"column": "balance", "policy": "UpdateIfLarger"}}


def test_a_handler_without_a_target_is_rejected():
    with pytest.raises(ValueError, match="target"):
        BlockTableWriteHandler().to_dict()


# ---------------------------------------------------------------- cluster routing

@pytest.mark.parametrize("config,cluster", [
    (BlockCallConfig(block_id="0x1"), "block"),
    (BundleCallConfig(bundle_id=1), "bundle"),
    (DirectCallConfig(func_id="f"), "block"),
])
def test_cluster_comes_from_the_call_config_alone(config, cluster):
    assert _route_cluster(config, BlockTableWriteHandler(target="t")) == cluster
    assert _route_cluster(config, None) == cluster


def test_a_block_writer_needs_an_anchored_config():
    """DirectCallConfig has no anchor to give; the worker would only say so in the write stage,
    after every call has run."""
    with pytest.raises(ValueError, match="no anchor"):
        _check_handler_cluster(BlockTableWriteHandler(target="t"), "block",
                               DirectCallConfig(func_id="f"))


@pytest.mark.parametrize("config", [
    BlockCallConfig(block_id="0x1"),
    BundleCallConfig(bundle_id=1),
])
def test_an_anchored_config_passes_the_check(config):
    _check_handler_cluster(BlockTableWriteHandler(target="t"), "block", config)


def test_other_handlers_are_not_restricted():
    for handler in (ReturnValueHandler(), NormalTableWriteHandler(target="t"),
                    TimeTableWriteHandler(target="t")):
        _check_handler_cluster(handler, "block", DirectCallConfig(func_id="f"))


# ---------------------------------------------------------------- bundle template

def test_the_template_fills_in_a_bundle_id():
    tpl = BundleCallConfigTemplate(sources=[{"table_id": SRC, "func_id": "f"}])
    c = tpl.for_bundle(42)
    assert isinstance(c, BundleCallConfig) and wire(c)["bundleId"] == 42


def test_the_template_is_not_consumed_by_instantiating_it():
    tpl = BundleCallConfigTemplate(sources=[{"table_id": SRC, "func_id": "f"}])
    assert wire(tpl.for_bundle(1))["bundleId"] == 1
    assert wire(tpl.for_bundle(2))["bundleId"] == 2


# ---------------------------------------------------------------- Pipeline

def test_pipeline_takes_sources_target_requires():
    p = Pipeline(
        sources=[{"table_id": SRC, "func_id": "demo.f", "args_tmpl": [ROW]}],
        requires="token.t.op",
        target="demo.out",
    )
    assert p.target == "demo.out"
    assert p.requires == ["token.t.op"]
    assert p._source_names() == [SRC]


def test_pipeline_requires_accepts_a_list_and_defaults_to_empty():
    p = Pipeline(sources=[{"table_id": SRC, "func_id": "f"}], target="t")
    assert p.requires == []
    p2 = Pipeline(sources=[{"table_id": SRC, "func_id": "f"}], target="t",
                  requires=["a.op", "b.op"])
    assert p2.requires == ["a.op", "b.op"]


def test_pipeline_sources_feed_the_call_config_unchanged():
    """Pipeline sources have the call config's shape, so they are passed down unchanged."""
    p = Pipeline(sources=[{"table_id": SRC, "func_id": "demo.f", "args_tmpl": [ROW]}],
                 target="demo.out")
    c = BlockCallConfig(block_id="0x1", sources=p._trigger_sources())
    assert wire(c)["sources"][0]["func_id"] == "demo.f"


def test_upstream_dedupes_a_dual_membership_table():
    p = Pipeline(sources=[{"table_id": SRC, "func_id": "f"}], target="t", requires=[SRC, "x.op"])
    assert p._upstream_names() == [SRC, "x.op"]


def test_pipeline_needs_sources_and_a_target():
    with pytest.raises(ValueError, match="source"):
        Pipeline(sources=[], target="t")
    with pytest.raises(ValueError, match="target"):
        Pipeline(sources=[{"table_id": SRC, "func_id": "f"}], target=None)


def test_trigger_class_is_gone():
    """No Trigger class: sources are plain dicts in the call config's format."""
    import blockx
    assert not hasattr(blockx, "Trigger")
    assert "Trigger" not in blockx.__all__


def test_old_names_are_gone():
    import blockx
    for name in ("SOURCE_ROW", "BlockTableCallConfig", "InputsCallConfig",
                 "BlockBundleCallConfig", "BlockBundleCallConfigTemplate"):
        assert not hasattr(blockx, name), name
