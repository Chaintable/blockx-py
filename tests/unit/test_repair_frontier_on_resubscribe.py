"""Hole repair right after realtime resubscribes, with stubs only.

A fresh subscription replays from `lookback` blocks below the head, and with a `requires` table
still catching up it delivers nothing until that table's consensus reaches the replay start --
on hood that was two hours. Pinned here:
  - a fresh subscription drops the previous subscription's frontier (None) instead of leaving
    repair stuck below where the old one stopped;
  - with no frontier, repair fills what upstream already has, but stays clear of the heights
    the fresh subscription is about to replay;
  - once the subscription delivers, realtime publishes the frontier exactly as before.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import math

import pytest

from blockx import _pipeline as P
from blockx import Pipeline

SOURCE = "chain.trace.hood"
REQUIRES = "contract.raw_contract.hood"
TARGET = "token.token_transfer.hood"

HEAD = 1_000_000          # where the source is (live)
X = 900_000               # the last height the target processed before the outage
Z = 990_000               # the requires table's consensus, still filling its own hole
LOOKBACK = 100
INTERVAL_S = 0.25


def settle_for(interval_s):
    return math.ceil(P.REPAIR_SETTLE_S / interval_s)


@pytest.fixture
def upstream(monkeypatch):
    heights = {SOURCE: HEAD, REQUIRES: Z}
    covered = {TARGET: [(0, X)]}
    monkeypatch.setattr(P, "_upstream_heights", lambda names, wait_out_throttle=True:
                        {n: heights[n] for n in names})
    monkeypatch.setattr(P, "_covered_intervals", lambda name, wait_out_throttle=True:
                        covered[name])
    monkeypatch.setattr(P, "REALTIME_RESTART_WAIT_S", 0)
    return heights


class Event:
    def __init__(self, height):
        self.block_id = f"0x{height:x}"
        self.block_height = height
        self.block_timestamp = "2026-11-10T00:00:00Z"


class Sub:
    """A subscription that delivers `heights` and then ends (as when the stream gives up)."""

    def __init__(self, heights=()):
        self._heights = heights

    def listen(self):
        for h in self._heights:
            yield Event(h)

    def close(self):
        pass


def a_pipeline():
    return Pipeline(sources=[{"table_id": SOURCE, "func_id": "demo.f"}], target=TARGET,
                    requires=[REQUIRES])


def a_repair():
    repair = P._HoleRepair(TARGET, "hood", 0, [SOURCE, REQUIRES], lookback=LOOKBACK)
    repair.frontier = X + 1      # left by the previous subscription, which stopped at X
    return repair


def test_a_fresh_subscription_that_delivers_nothing_lets_repair_fill_what_upstream_has(
        upstream, monkeypatch):
    repair = a_repair()
    repair.scan(repair.frontier, INTERVAL_S)
    assert repair._ranges == [], "the previous subscription's frontier hides the hole"

    # waiting on the requires table: the fresh subscription delivers nothing before it ends
    monkeypatch.setattr(P, "_subscribe", lambda *a: Sub())
    assert a_pipeline()._subscribe_and_process(lambda blk: None, LOOKBACK, repair=repair) is False
    assert repair.frontier is None, "a fresh subscription must not keep the old frontier"

    repair.scan(repair.frontier, INTERVAL_S)
    assert repair._ranges == [(X + 1, Z - settle_for(INTERVAL_S))]


def test_with_no_frontier_repair_stays_clear_of_the_replay_window(upstream):
    """The replay starts `lookback - 1` below the chain head, which is at or above the upstream
    consensus; on a slow chain `lookback` is wider than the settle margin and must win."""
    upstream[REQUIRES] = HEAD
    repair = a_repair()
    interval_s = 12.0
    assert settle_for(interval_s) < LOOKBACK

    repair.scan(None, interval_s)
    # the first replayed height is HEAD - LOOKBACK + 1
    assert repair._ranges == [(X + 1, HEAD - LOOKBACK)]


def test_once_the_subscription_delivers_realtime_publishes_the_frontier_as_before(
        upstream, monkeypatch):
    async def run(triple, *a, **kw):
        return triple["height"], True, "", "", 0

    monkeypatch.setattr(P, "_run_one_block_async", run)
    first = HEAD - LOOKBACK + 1
    monkeypatch.setattr(P, "_subscribe", lambda *a: Sub([first]))
    repair = a_repair()
    a_pipeline()._subscribe_and_process(lambda blk: None, LOOKBACK, repair=repair)
    # still running, or done with the next one not handed over yet
    assert repair.frontier in (first, first + 1)

    repair.scan(repair.frontier, INTERVAL_S)
    top = min(Z, repair.frontier - 1) - settle_for(INTERVAL_S)
    assert repair._ranges == [(X + 1, top)]
