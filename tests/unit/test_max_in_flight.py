"""map_submit caps in-flight tasks at MAX_IN_FLIGHT (blockx/_async_engine.py).

The proxy holds one connection to the worker per in-flight task, so an unbounded run exhausts its
file descriptors. The cap must hold whatever the caller passes as concurrency.
"""

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _async_engine as E


def _peak_in_flight(n_items, concurrency=None):
    """Run n_items through map_submit; return (results, peak number of run_one alive at once)."""
    state = {"now": 0, "peak": 0}

    async def run_one(item, gate):
        state["now"] += 1
        state["peak"] = max(state["peak"], state["now"])
        await asyncio.sleep(0.01)
        state["now"] -= 1
        return item

    results = list(E.map_submit(range(n_items), run_one, concurrency=concurrency, label="t"))
    return results, state["peak"]


def test_default_cap_is_500():
    assert E.MAX_IN_FLIGHT == 500


def test_default_concurrency_is_capped(monkeypatch):
    monkeypatch.setattr(E, "MAX_IN_FLIGHT", 5)
    results, peak = _peak_in_flight(40)
    assert sorted(results) == list(range(40))
    assert peak == 5


def test_explicit_concurrency_above_cap_is_clamped(monkeypatch):
    monkeypatch.setattr(E, "MAX_IN_FLIGHT", 5)
    results, peak = _peak_in_flight(40, concurrency=100)
    assert sorted(results) == list(range(40))
    assert peak == 5


@pytest.mark.parametrize("concurrency", [1, 3])
def test_explicit_concurrency_below_cap_still_applies(monkeypatch, concurrency):
    monkeypatch.setattr(E, "MAX_IN_FLIGHT", 5)
    results, peak = _peak_in_flight(40, concurrency=concurrency)
    assert sorted(results) == list(range(40))
    assert peak == concurrency
