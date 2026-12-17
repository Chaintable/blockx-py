"""The realtime replay is trimmed to what Subscribe can replay (blockx/_pipeline.py).

BlockDB refuses a lookback whose first block is older than subscribe.max_lookback (an hour) with
INVALID_ARGUMENT. On a slow chain DEFAULT_LOOKBACK blocks span more than that -- metis makes a
block about every 36 seconds -- so every (re)subscribe was refused until enough new blocks came
in. Pinned here: the replay count is cut to the blocks inside the window, dated from
chain.block the way the server dates them, and left alone whenever the server would accept it or
that cannot be told. The heights cut off still reach the target: a block target's hole repair
fills them, a target without `_height` gets them handed to its repair.
"""

import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _pipeline as P

HEAD = 23_530_100
BUDGET_S = P.SUBSCRIBE_MAX_LOOKBACK_S - P.SUBSCRIBE_LOOKBACK_SLACK_S


def fit(chain, lookback):
    return P._fit_lookback(chain, lookback)[0]


def _iso(age_s):
    return datetime.fromtimestamp(time.time() - age_s, timezone.utc).isoformat()


@pytest.fixture
def chain_block(monkeypatch):
    """chain.block.<chain> whose head is HEAD; `state` sets the block interval / head age /
    missing heights / timestamps, and records the reads."""
    state = {"interval_s": 40.0, "head_age_s": 0.0, "missing": set(), "no_ts": set(),
             "reads": []}

    def fetch(chain, lo, hi, **k):
        state["reads"].append((chain, lo, hi))
        return [{"id": f"0x{h:x}", "height": h,
                 "timestamp": None if h in state["no_ts"] else
                 _iso(state["head_age_s"] + (HEAD - h) * state["interval_s"])}
                for h in range(lo, hi + 1) if h not in state["missing"]]

    monkeypatch.setattr(P, "_chain_block_table", lambda chain, **k: f"chain.block.{chain}")
    monkeypatch.setattr(P, "_covered_intervals", lambda name, **k: [(0, HEAD)])
    monkeypatch.setattr(P, "_fetch_block_triples", fetch)
    return state


def test_limit_and_slack():
    assert P.SUBSCRIBE_MAX_LOOKBACK_S == 3600
    assert P.SUBSCRIBE_LOOKBACK_SLACK_S == 30


def test_a_fast_chain_keeps_the_whole_lookback(chain_block):
    chain_block["interval_s"] = 2.0
    assert fit("op", 100) == 100


def test_a_slow_chain_is_trimmed_to_the_window(chain_block):
    # 40s a block: 100 blocks reach back 99*40 = 3,960s, which the server refuses; blocks
    # HEAD .. HEAD-89 are at most 89*40 = 3,560s old, HEAD-90 is 3,600s
    assert P._fit_lookback("metis", 100) == (90, HEAD)


@pytest.mark.parametrize("interval_s", [35.0, 36.0])
def test_a_window_the_server_accepts_keeps_every_block(chain_block, interval_s):
    # 100 blocks at 35s reach back 57m45s, at 36s 59m24s: inside the hour, so nothing is cut --
    # on a target without `_height` the replay is the only thing that reprocesses them
    chain_block["interval_s"] = interval_s
    assert fit("metis", 100) == 100


def test_the_head_is_the_highest_block_not_the_last_interval(chain_block, monkeypatch):
    # a rewritten height can leave a nested single-height row that sorts after the big one
    monkeypatch.setattr(P, "_covered_intervals",
                        lambda name, **k: [(0, HEAD), (HEAD - 500, HEAD - 500)])
    assert P._fit_lookback("metis", 100) == (90, HEAD)


def test_the_window_reads_the_lookback_below_the_head_once(chain_block):
    fit("metis", 100)
    assert chain_block["reads"] == [("metis", HEAD - 99, HEAD)]


def test_a_stalled_chain_starts_live(chain_block):
    chain_block["head_age_s"] = BUDGET_S + 1
    assert fit("metis", 100) == 0


def test_missing_heights_are_skipped_so_the_window_starts_on_a_real_block(chain_block):
    # HEAD-89 is missing: the oldest block inside the window is HEAD-88, so 89 blocks
    chain_block["missing"] = {HEAD - 89}
    assert fit("metis", 100) == 89


def test_an_unreadable_timestamp_keeps_the_lookback(chain_block):
    chain_block["no_ts"] = {HEAD - 5}
    assert P._fit_lookback("metis", 100) == (100, None)


def test_a_failed_read_keeps_the_lookback(chain_block, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("proxy unavailable")
    monkeypatch.setattr(P, "_fetch_block_triples", boom)
    assert P._fit_lookback("metis", 100) == (100, None)


def test_no_chain_block_rows_keeps_the_lookback(chain_block, monkeypatch):
    monkeypatch.setattr(P, "_covered_intervals", lambda name, **k: [])
    assert P._fit_lookback("metis", 100) == (100, None)


def test_no_blocks_read_back_keeps_the_lookback(chain_block, monkeypatch):
    # coverage says there are blocks but the scan returns none: their age cannot be told
    monkeypatch.setattr(P, "_fetch_block_triples", lambda *a, **k: [])
    assert P._fit_lookback("metis", 100) == (100, None)


def test_zero_lookback_reads_nothing(chain_block):
    assert fit("metis", 0) == 0
    assert chain_block["reads"] == []


def test_never_more_than_asked(chain_block):
    chain_block["interval_s"] = 1.0
    assert fit("metis", 10) == 10


# ------------------------------------------------------------------ the realtime loop

class Sub:
    """Subscribe as BlockDB places a lookback: refused when its first block is too old."""

    def __init__(self, lookback, interval_s):
        self.lookback = lookback
        self.interval_s = interval_s

    def listen(self):
        if self.lookback and (self.lookback - 1) * self.interval_s > P.SUBSCRIBE_MAX_LOOKBACK_S:
            raise RuntimeError(f"INVALID_ARGUMENT: lookback {self.lookback} reaches back "
                               f"beyond the 1h0m0s subscribe.max_lookback")
        return iter(())

    def close(self):
        pass


@pytest.fixture
def subscribed(chain_block, monkeypatch):
    asked = []

    def subscribe(cls, tables, requires, lookback, readiness):
        asked.append(lookback)
        return Sub(lookback, chain_block["interval_s"])

    monkeypatch.setattr(P, "_subscribe", subscribe)
    monkeypatch.setattr(P, "REALTIME_RESTART_WAIT_S", 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "metis")
    return asked


def _pipe():
    # P.Pipeline, not an import of it: another test reloads the module, which makes a new class
    return P.Pipeline(sources=[{"table_id": "chain.trace.metis", "func_id": "demo.f"}],
                    target="chaintabledev.out.metis")


def test_a_slow_chain_subscribes_with_the_trimmed_lookback(subscribed, capsys):
    assert _pipe()._subscribe_and_process(lambda blk: None, 100) is False
    out = capsys.readouterr().out
    assert subscribed == [90]
    assert "replaying 90 blocks instead of 100" in out
    assert "replaying the last 90 blocks first" in out
    assert "subscription error" not in out, "the server would have refused the lookback"


def test_a_fast_chain_subscribes_as_asked(subscribed, chain_block, capsys):
    chain_block["interval_s"] = 2.0
    _pipe()._subscribe_and_process(lambda blk: None, 100)
    assert subscribed == [100]
    assert "instead of" not in capsys.readouterr().out


def test_without_block_sources_the_lookback_is_passed_through(subscribed, monkeypatch):
    def no_chain(self):
        raise RuntimeError("not a block table")
    monkeypatch.setattr(P.Pipeline, "_chain", no_chain)
    _pipe()._subscribe_and_process(lambda blk: None, 100)
    assert subscribed == [100]


def _dropped_repair():
    return P._DroppedRepair("chaintabledev.out.metis", "metis", 0, ["chain.trace.metis"],
                            lookback=100)


def test_a_target_without_height_gets_the_cut_heights_repaired(subscribed, capsys):
    # an L1 or time target has no `_height` for the hole repair to find them in: the heights the
    # replay leaves out go to its repair instead
    repair = _dropped_repair()
    _pipe()._subscribe_and_process(lambda blk: None, 100, repair=repair)
    assert subscribed == [90]
    assert repair.pending() == [(HEAD - 99, HEAD - 90)]
    assert f"the repair processes {HEAD - 99:,}-{HEAD - 90:,}" in capsys.readouterr().out


def test_a_target_without_height_replays_a_window_inside_the_hour_in_full(subscribed, chain_block):
    # the review case: 35s a block, the restart overlap reaches back 57m45s -- all 100 replayed
    chain_block["interval_s"] = 35.0
    repair = _dropped_repair()
    _pipe()._subscribe_and_process(lambda blk: None, 100, repair=repair)
    assert subscribed == [100]
    assert repair.pending() == []
