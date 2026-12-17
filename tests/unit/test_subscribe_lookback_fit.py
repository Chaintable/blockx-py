"""The realtime replay is trimmed to what Subscribe can replay (blockx/_pipeline.py).

BlockDB refuses a lookback whose first block is older than subscribe.max_lookback (an hour) with
INVALID_ARGUMENT. On a slow chain DEFAULT_LOOKBACK blocks span more than that -- metis makes a
block about every 36 seconds -- so every (re)subscribe was refused until enough new blocks came
in. Pinned here: the full lookback is always asked for first, since only the server knows its
newest block and its clock; once it refuses, the next subscription replays the blocks inside the
window, dated from chain.block the way the server dates them, and left alone whenever that
cannot be told.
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
    assert P._fit_lookback("op", 100) == 100


def test_a_slow_chain_is_trimmed_to_the_window(chain_block):
    # 40s a block: 100 blocks reach back 99*40 = 3,960s, which the server refuses; blocks
    # HEAD .. HEAD-89 are at most 89*40 = 3,560s old, HEAD-90 is 3,600s
    assert P._fit_lookback("metis", 100) == 90


@pytest.mark.parametrize("interval_s", [35.0, 36.0])
def test_a_window_the_server_accepts_keeps_every_block(chain_block, interval_s):
    # 100 blocks at 35s reach back 57m45s, at 36s 59m24s: inside the hour, so nothing is cut --
    # on a target without `_height` the replay is the only thing that reprocesses them
    chain_block["interval_s"] = interval_s
    assert P._fit_lookback("metis", 100) == 100


def test_the_head_is_the_highest_block_not_the_last_interval(chain_block, monkeypatch):
    # a rewritten height can leave a nested single-height row that sorts after the big one
    monkeypatch.setattr(P, "_covered_intervals",
                        lambda name, **k: [(0, HEAD), (HEAD - 500, HEAD - 500)])
    assert P._fit_lookback("metis", 100) == 90


def test_the_window_reads_the_lookback_below_the_head_once(chain_block):
    P._fit_lookback("metis", 100)
    assert chain_block["reads"] == [("metis", HEAD - 99, HEAD)]


def test_a_stalled_chain_starts_live(chain_block):
    chain_block["head_age_s"] = BUDGET_S + 1
    assert P._fit_lookback("metis", 100) == 0


def test_missing_heights_are_skipped_so_the_window_starts_on_a_real_block(chain_block):
    # HEAD-89 is missing: the oldest block inside the window is HEAD-88, so 89 blocks
    chain_block["missing"] = {HEAD - 89}
    assert P._fit_lookback("metis", 100) == 89


def test_an_unreadable_timestamp_keeps_the_lookback(chain_block):
    chain_block["no_ts"] = {HEAD - 5}
    assert P._fit_lookback("metis", 100) == 100


def test_a_failed_read_keeps_the_lookback(chain_block, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("proxy unavailable")
    monkeypatch.setattr(P, "_fetch_block_triples", boom)
    assert P._fit_lookback("metis", 100) == 100


def test_no_chain_block_rows_keeps_the_lookback(chain_block, monkeypatch):
    monkeypatch.setattr(P, "_covered_intervals", lambda name, **k: [])
    assert P._fit_lookback("metis", 100) == 100


def test_no_blocks_read_back_keeps_the_lookback(chain_block, monkeypatch):
    # coverage says there are blocks but the scan returns none: their age cannot be told
    monkeypatch.setattr(P, "_fetch_block_triples", lambda *a, **k: [])
    assert P._fit_lookback("metis", 100) == 100


def test_zero_lookback_reads_nothing(chain_block):
    assert P._fit_lookback("metis", 0) == 0
    assert chain_block["reads"] == []


def test_never_more_than_asked(chain_block):
    chain_block["interval_s"] = 1.0
    assert P._fit_lookback("metis", 10) == 10


# ------------------------------------------------------------------ the realtime loop

class Sub:
    """Subscribe as BlockDB places a lookback: counted down from its own newest block, which can be
    `server_ahead` blocks past the one read here, and refused when its first block is too old."""

    def __init__(self, lookback, state):
        self.lookback = lookback
        self.state = state

    def listen(self):
        st = self.state
        if st.get("error"):
            raise RuntimeError(st["error"])
        oldest_age = (st["head_age_s"]
                      + (self.lookback - 1 - st.get("server_ahead", 0)) * st["interval_s"])
        if self.lookback and oldest_age > P.SUBSCRIBE_MAX_LOOKBACK_S:
            raise RuntimeError(f"INVALID_ARGUMENT: lookback {self.lookback} on table "
                               f"\"chain.trace.metis\" reaches back {oldest_age:.0f}s, beyond the "
                               f"1h0m0s subscribe.max_lookback")
        return iter(())

    def close(self):
        pass


@pytest.fixture
def subscribed(chain_block, monkeypatch):
    asked = []

    def subscribe(cls, tables, requires, lookback, readiness):
        asked.append(lookback)
        return Sub(lookback, chain_block)

    monkeypatch.setattr(P, "_subscribe", subscribe)
    monkeypatch.setattr(P, "REALTIME_RESTART_WAIT_S", 0)
    monkeypatch.setattr(P.Pipeline, "_chain", lambda self: "metis")
    return asked


def _pipe():
    # P.Pipeline, not an import of it: another test reloads the module, which makes a new class
    return P.Pipeline(sources=[{"table_id": "chain.trace.metis", "func_id": "demo.f"}],
                      target="chaintabledev.out.metis")


def _run(pipe, n, capsys, **kw):
    """n (re)subscriptions in a row, as update() makes them; the output of each."""
    outs = []
    for _ in range(n):
        pipe._subscribe_and_process(lambda blk: None, 100, **kw)
        outs.append(capsys.readouterr().out)
    return outs


def test_the_full_lookback_is_asked_first(subscribed, chain_block, capsys):
    _pipe()._subscribe_and_process(lambda blk: None, 100)
    out, err = capsys.readouterr()
    assert subscribed == [100]
    assert chain_block["reads"] == [], "nothing is read before the server has a say"
    # expected on a slow chain, so said in one line rather than as an error with a stack
    assert "the server will not replay 100 blocks" in out
    assert "subscription error" not in out and "Traceback" not in err


def test_another_subscription_error_still_shows_its_stack(subscribed, chain_block, capsys):
    chain_block["error"] = "UNAVAILABLE: broken pipe"
    _pipe()._subscribe_and_process(lambda blk: None, 100)
    out, err = capsys.readouterr()
    assert "subscription error" in out and "Traceback" in err


def test_a_refused_lookback_is_trimmed_on_the_next_subscription(subscribed, capsys):
    _first, second = _run(_pipe(), 2, capsys)
    assert subscribed == [100, 90]
    assert "replaying 90 blocks instead of 100" in second
    assert "replaying the last 90 blocks first" in second
    assert "subscription error" not in second


def test_every_later_resubscribe_asks_for_the_full_lookback_again(subscribed, capsys):
    _run(_pipe(), 3, capsys)
    assert subscribed == [100, 90, 100]


@pytest.mark.parametrize("head_age_s,server_ahead", [
    (15.0, 0),   # 36s a block, newest 15s old: the first block is 59m39s old
    (37.0, 1),   # read here it is 1h0m1s old, but the server counts from a block that came since
])
def test_a_window_the_server_accepts_is_never_cut(subscribed, chain_block, capsys,
                                                  head_age_s, server_ahead):
    chain_block.update(interval_s=36.0, head_age_s=head_age_s, server_ahead=server_ahead)
    (out,) = _run(_pipe(), 1, capsys)
    assert subscribed == [100]
    assert "subscription error" not in out


def test_another_subscription_error_does_not_trim(subscribed, chain_block, capsys):
    chain_block["error"] = "UNAVAILABLE: broken pipe"
    _run(_pipe(), 2, capsys)
    assert subscribed == [100, 100]


def test_a_fast_chain_subscribes_as_asked(subscribed, chain_block, capsys):
    chain_block["interval_s"] = 2.0
    (out,) = _run(_pipe(), 1, capsys)
    assert subscribed == [100]
    assert "instead of" not in out
    assert chain_block["reads"] == []


def test_without_block_sources_the_lookback_is_passed_through(subscribed, monkeypatch, capsys):
    def no_chain(self):
        raise RuntimeError("not a block table")
    monkeypatch.setattr(P.Pipeline, "_chain", no_chain)
    _run(_pipe(), 2, capsys)
    assert subscribed == [100, 100]


def _dropped_repair():
    return P._DroppedRepair("chaintabledev.out.metis", "metis", 0, ["chain.trace.metis"],
                            lookback=100)


def test_the_cut_heights_are_not_handed_to_the_repair(subscribed, capsys):
    # They are older than everything the replay delivers: on a plain table keyed without a
    # `condition`, writing one of them after a newer block rolls the row back. Untrimmed, the
    # server would refuse the subscription until the window slid past them anyway.
    repair = _dropped_repair()
    _run(_pipe(), 2, capsys, repair=repair)
    assert subscribed == [100, 90]
    assert repair.pending() == []
