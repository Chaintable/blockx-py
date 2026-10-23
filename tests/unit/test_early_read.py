"""Pipeline's readiness (early read) handling, with stubs only.

Deduplication and alignment live in blockdb-py's `Subscribe`: `listen()` yields each height
once, a source counts at whichever announcement comes first, and a `requires` table only on the
committed one. So `_blocks` is a pass-through, and what is left for Pipeline is:
  1. `_subscribe` always passes readiness **explicitly** (blockdb-py's default is RowsReady, so
     leaving it out could never turn it off);
  2. the default is RowsReady;
  3. an older blockdb-py (a Subscribe without readiness / requires / lookback) is refused with a
     clear error rather than silently degraded;
  4. `_blocks` does not deduplicate on its own -- pinned so nobody adds it back.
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
    """The current Subscribe shape: listen() yields aligned blocks."""

    def __init__(self, heights):
        self._heights = heights

    def listen(self):
        for h in self._heights:
            yield Blk(h)


# ---------------------------------------------------------------- _blocks is a pass-through

def test_blocks_is_a_pass_through():
    """Alignment and dedup are Subscribe's; Pipeline must not add a layer of its own."""
    pipe = a_pipeline()
    assert [b.height for b in pipe._blocks(FakeSub([100, 101, 102]))] == [100, 101, 102]


def test_blocks_does_not_dedupe_any_more():
    """Dedup belongs to Subscribe. A second layer here would swallow a genuine replay, and
    Subscribe already guarantees each height comes once."""
    pipe = a_pipeline()
    assert [b.height for b in pipe._blocks(FakeSub([100, 100]))] == [100, 100]


def test_blocks_is_the_same_with_requires():
    """With or without requires, it is the same path."""
    pipe = a_pipeline(requires=[CONTRACT])
    assert [b.height for b in pipe._blocks(FakeSub([7]))] == [7]


# ---------------------------------------------------------------- _subscribe

class NewSubscribe:
    def __init__(self, tables=None, requires=None, lookback=100, readiness=RowsReady):
        self.tables, self.requires = tables, requires
        self.lookback, self.readiness = lookback, readiness


class EarlyReadSubscribe:
    """The pre-rename shape, early_read=. A hard rename: it must raise so blockdb-py gets upgraded."""

    def __init__(self, tables=None, requires=None, lookback=100, early_read=True):
        pass


class OldSubscribe:
    """The oldest shape: start_at plus a separate Aligned."""

    def __init__(self, tables=None, start_at=None, early_read=True):
        self.tables, self.start_at, self.early_read = tables, start_at, early_read


def test_subscribe_always_passes_readiness_explicitly():
    """blockdb-py defaults to RowsReady, so leaving it out could never turn it off."""
    on = P._subscribe(NewSubscribe, [TRACE], [], 100, RowsReady)
    assert on.readiness is RowsReady
    off = P._subscribe(NewSubscribe, [TRACE], [], 100, Committed)
    assert off.readiness is Committed, "a Committed pipeline got Subscribe's default"


def test_an_early_read_blockdb_py_is_reported():
    with pytest.raises(RuntimeError, match="readiness"):
        P._subscribe(EarlyReadSubscribe, [TRACE], [], 100, RowsReady)


def test_pipeline_rejects_non_enum_readiness():
    for bad in (True, False, "committed"):
        with pytest.raises(TypeError):
            a_pipeline(readiness=bad)
    with pytest.raises(TypeError):
        a_pipeline(early_read=False)   # the old name is gone
    assert a_pipeline(readiness=Committed).readiness is Committed


def test_subscribe_passes_sources_requires_and_lookback():
    sub = P._subscribe(NewSubscribe, [TRACE], [CONTRACT], 42, RowsReady)
    assert sub.tables == [TRACE]
    assert sub.requires == [CONTRACT]
    assert sub.lookback == 42


def test_pipeline_defaults_to_rows_ready():
    assert a_pipeline().readiness is None   # None = RowsReady, resolved when subscribing (blockdb is imported lazily)


def test_an_old_blockdb_py_is_reported_not_silently_used():
    """An old Subscribe has no requires / lookback: running on it would drop the alignment."""
    with pytest.raises(RuntimeError, match="requires"):
        P._subscribe(OldSubscribe, [TRACE], [], 100, RowsReady)
    with pytest.raises(RuntimeError, match="requires"):
        P._subscribe(OldSubscribe, [TRACE], [], 100, Committed)


# ------------------------------------------- the event's field names (WorldStateReadyEvent)

def test_the_realtime_loop_reads_the_event_field_names(monkeypatch):
    """`WorldStateReadyEvent`'s fields are block_id / block_height / block_timestamp.

    Reading `.id` / `.height` instead does not raise -- it gets "" and 0, every block then fails
    the origin check, and realtime silently submits nothing. This pins it.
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

    assert submitted, "nothing was submitted -- the event was probably read as .id/.height"
    assert submitted[0]["id"] == "0x64"
    assert submitted[0]["height"] == 100
    assert submitted[0]["timestamp"] == "2026-09-16T00:00:00Z"


class FakeEventSub:
    """A current-shape subscription: listen() yields WorldStateReadyEvent."""

    def listen(self):
        from blockdb import WorldStateReadyEvent
        yield WorldStateReadyEvent(block_id="0x64", block_height=100,
                                   block_timestamp="2026-09-16T00:00:00Z")

    def close(self):
        pass
