"""Pipeline 早读（early_read）的逻辑测试（不连后端，全靠桩）。

三期之后，**去重和对齐都搬进了 blockdb-py 的 `Subscribe`**：`listen()` 一个高度只吐一次，
来源表按先到者为准、requires 只认落库事件。所以 Pipeline 这边原来那套 `_RecentHeights` +
`_blocks` 里分两条路（直通 / Aligned）的逻辑整个没有了，`_blocks` 就是透传。

留在这里的是 Pipeline 自己还负责的部分：
  1. `_subscribe` 两个方向都**显式**传 early_read（blockdb-py 那边默认开，省略就等于没关掉）；
  2. 默认开；
  3. 老版本 blockdb-py（Subscribe 还是 start_at + 独立 Aligned）报清楚的错，而不是静默降级；
  4. `_blocks` 不再自己去重——这条留一个钉子，免得以后有人"顺手"加回来。

跑法：`python3 -m pytest test/test_early_read.py`。test/ 在 .gitignore 里，不进 git。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pytest

from blockx import _pipeline as P
from blockx import Pipeline
from blockdb import Committed, RowsReady


TRACE = "chain.trace.eth"
CONTRACT = "contract.raw_contract.eth"
TARGET = "token.token_transfer.eth"


def a_pipeline(**kw):
    kw.setdefault("sources", [{"table_id": TRACE, "func_id": "demo.f"}])
    kw.setdefault("target", TARGET)
    return Pipeline(**kw)


class Blk:
    def __init__(self, height):
        self.id = f"0x{height:x}"
        self.height = height
        self.timestamp = "2026-09-16T00:00:00Z"


class FakeSub:
    """三期之后的 Subscribe 形状：listen() 直接吐对齐后的 Block。"""

    def __init__(self, heights):
        self._heights = heights

    def listen(self):
        for h in self._heights:
            yield Blk(h)


# ---------------------------------------------------------------- _blocks 是透传

def test_blocks_is_a_pass_through():
    """对齐和去重都在 Subscribe 里了，Pipeline 不该再插一层。"""
    pipe = a_pipeline()
    assert [b.height for b in pipe._blocks(FakeSub([100, 101, 102]))] == [100, 101, 102]


def test_blocks_does_not_dedupe_any_more():
    """钉子：去重归 Subscribe。这里再加一层的话，一个真·重放就会被吞掉，
    而 Subscribe 已经保证了一个高度只来一次。"""
    pipe = a_pipeline()
    assert [b.height for b in pipe._blocks(FakeSub([100, 100]))] == [100, 100]


def test_blocks_is_the_same_with_requires():
    """以前有 depends 就换一条 Aligned 分支；现在两种情况同一条路。"""
    pipe = a_pipeline(requires=[CONTRACT])
    assert [b.height for b in pipe._blocks(FakeSub([7]))] == [7]


# ---------------------------------------------------------------- _subscribe

class NewSubscribe:
    def __init__(self, tables=None, requires=None, lookback=100, readiness=RowsReady):
        self.tables, self.requires = tables, requires
        self.lookback, self.readiness = lookback, readiness


class EarlyReadSubscribe:
    """改名前的形状：early_read=。硬改名，必须报错让人升 blockdb-py。"""

    def __init__(self, tables=None, requires=None, lookback=100, early_read=True):
        pass


class OldSubscribe:
    """三期之前的形状：start_at + 独立的 Aligned。"""

    def __init__(self, tables=None, start_at=None, early_read=True):
        self.tables, self.start_at, self.early_read = tables, start_at, early_read


def test_subscribe_always_passes_readiness_explicitly():
    """blockdb-py 那边默认 RowsReady，省略就等于关不掉。"""
    on = P._subscribe(NewSubscribe, [TRACE], [], 100, RowsReady)
    assert on.readiness is RowsReady
    off = P._subscribe(NewSubscribe, [TRACE], [], 100, Committed)
    assert off.readiness is Committed, "Committed 的管线拿到了 Subscribe 的默认值"


def test_an_early_read_blockdb_py_is_reported():
    with pytest.raises(RuntimeError, match="readiness"):
        P._subscribe(EarlyReadSubscribe, [TRACE], [], 100, RowsReady)


def test_pipeline_rejects_non_enum_readiness():
    for bad in (True, False, "committed"):
        with pytest.raises(TypeError):
            a_pipeline(readiness=bad)
    with pytest.raises(TypeError):
        a_pipeline(early_read=False)   # 旧名已删
    assert a_pipeline(readiness=Committed).readiness is Committed


def test_subscribe_passes_sources_requires_and_lookback():
    sub = P._subscribe(NewSubscribe, [TRACE], [CONTRACT], 42, RowsReady)
    assert sub.tables == [TRACE]
    assert sub.requires == [CONTRACT]
    assert sub.lookback == 42


def test_pipeline_defaults_to_rows_ready():
    assert a_pipeline().readiness is None   # None = RowsReady，订阅时才解析（blockdb 是懒导入）


def test_an_old_blockdb_py_is_reported_not_silently_used():
    """老 Subscribe 没有 requires/lookback：拿它跑等于丢掉对齐，必须报错。"""
    with pytest.raises(RuntimeError, match="requires"):
        P._subscribe(OldSubscribe, [TRACE], [], 100, RowsReady)
    with pytest.raises(RuntimeError, match="requires"):
        P._subscribe(OldSubscribe, [TRACE], [], 100, Committed)


# ------------------------------------------- 订阅事件的字段名（三期改成 WorldStateReadyEvent）

def test_the_realtime_loop_reads_the_event_field_names(monkeypatch):
    """`WorldStateReadyEvent` 的字段是 block_id / block_height / block_timestamp。

    照旧读 `.id` / `.height` 不会报错——它会得到空串和 0，于是每个块都过不了 origin 检查，
    实时阶段静默地一个任务都不提交。这条就是钉这个。
    """
    from blockdb import WorldStateReadyEvent

    submitted = []
    async def fake_run(triple, *a, **kw):
        submitted.append(triple)
        return triple["height"], True, "", "", 0

    monkeypatch.setattr(P, "_run_one_block_async", fake_run)
    monkeypatch.setattr(P, "_subscribe",
                        lambda cls, tables, requires, lookback, readiness: FakeEventSub())
    monkeypatch.setattr(P, "_target_kind", lambda t: "block")

    pipe = a_pipeline()
    pipe._subscribe_and_process(lambda blk: None, 100, max_blocks=1, origin=1)

    assert submitted, "一个任务都没提交——多半是按 .id/.height 读了事件"
    assert submitted[0]["id"] == "0x64"
    assert submitted[0]["height"] == 100
    assert submitted[0]["timestamp"] == "2026-09-16T00:00:00Z"


class FakeEventSub:
    """三期形状的订阅：listen() 吐 WorldStateReadyEvent。"""

    def listen(self):
        from blockdb import WorldStateReadyEvent
        yield WorldStateReadyEvent(block_id="0x64", block_height=100,
                                   block_timestamp="2026-09-16T00:00:00Z")

    def close(self):
        pass
