"""A realtime block replaced at its height gives way to the newer one (stubs only, no network).

When the subscription announces a height again with another block (a reorg), the older block's
task must stop retrying -- it holds the realtime place the newer block waits for, and when it is
the reorged-out block no retry can succeed -- and its failure must not take the pipeline down.
Pinned here:
  - the retry loop stops on a replacement: before the first attempt, after a failed attempt, in
    the middle of a backoff wait, while a retry waits for a pacer place, and when the budget runs
    out on the attempt the replacement came in during; an attempt already running is never cut
    short;
  - the realtime loop: the replacement runs once the older block gives way (one block at a time:
    only after the older block's last attempt has ended) and the pipeline keeps going;
  - the replacement failing still raises -- that is how a restart fills the height;
  - the frontier handed to hole repair stays at the height while its replacement is still queued
    behind other heights, and moves on once the replacement is handed over;
  - A -> B -> A ends on A;
  - a deferred height, whose id comes from chain.block rather than from the event, is not taken
    for replaced by its own event;
  - the announcement record itself.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import asyncio
import contextlib
import threading
import time
from collections import defaultdict
from types import SimpleNamespace

import pytest

from blockx import _block_backfill as bb
from blockx import _pipeline as P
from blockx import Pipeline

SOURCE = "chain.event.metis"
TARGET = "price.liquidity_pool.metis"
H = 23_527_731
TS = "2026-12-16T03:46:12Z"


class Result:
    def __init__(self, ok, code="", message="", retryable=True):
        self.task_result = SimpleNamespace(success=ok, failure_code=code,
                                           failure_message=message, retryable=retryable)
        self.handler_result = {"written_rows": 1} if ok else None


def invalid(block_id):
    """What the chain node answers for a block it does not know: a reorged-out block, or one it
    has not synced yet (the two look the same)."""
    return Result(False, "CALL_FAILED", f"jsonrpc error code -39007: block {block_id} is invalid",
                  retryable=False)


def triple(block_id):
    return {"id": block_id, "height": H, "timestamp": TS}


# ---- the retry loop (fake clock) ----

class FakeClock:
    def __init__(self):
        self.now = 1000.0
        self.slept = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    c = FakeClock()
    monkeypatch.setattr(bb, "time", c)

    async def _sleep(seconds):
        c.sleep(seconds)

    monkeypatch.setattr(bb.asyncio, "sleep", _sleep)
    return c


@pytest.fixture
def attempts(monkeypatch):
    """Records each attempt's block id; `outcome` decides its result and `during` runs while the
    attempt is in flight."""
    rec = SimpleNamespace(ids=[], outcome=lambda t: invalid(t["id"]), during=lambda t: None)

    class Task:
        def __init__(self, t):
            self.t = t

        async def submit_async(self, timeout=None, gate=None):
            rec.ids.append(self.t["id"])
            rec.during(self.t)
            return rec.outcome(self.t)

    monkeypatch.setattr(bb, "_build_task", lambda t, *a: Task(t))
    return rec


def run_a(replaced):
    return asyncio.run(bb._run_one_block_async(
        triple("A"), [], lambda t: None, bb.DEFAULT_BLOCK_RETRY, None, None,
        bb.RETRY_BUDGET_S, replaced=replaced))


def test_a_block_replaced_before_it_starts_is_not_attempted(clock, attempts):
    height, ok, code, _msg, _w = run_a(lambda: True)
    assert (height, ok, code) == (H, False, bb.REPLACED)
    assert attempts.ids == [] and clock.slept == []


def test_a_failed_block_replaced_meanwhile_is_not_attempted_again(clock, attempts):
    replaced = [False]
    attempts.during = lambda t: replaced.__setitem__(0, True)   # the replacement arrives now
    _h, ok, code, msg, _w = run_a(lambda: replaced[0])
    assert (ok, code) == (False, bb.REPLACED)
    assert "-39007" in msg
    assert attempts.ids == ["A"]
    assert clock.slept == [], "it gives way at once instead of first waiting out a backoff"


def test_a_replacement_during_a_backoff_wait_ends_the_wait(clock, attempts):
    start = clock.now
    _h, _ok, code, _msg, _w = run_a(lambda: clock.now - start >= 20)
    assert code == bb.REPLACED
    assert attempts.ids == ["A"] * 5                 # at 0s, 1s, 3s, 7s and 15s
    assert max(clock.slept) <= bb.REPLACED_POLL_S    # each wait is polled
    assert sum(clock.slept) == 20, "the 16s wait that began at 15s ends at 20s"


def test_a_retry_waiting_for_a_place_makes_no_attempt_once_replaced(clock, attempts):
    """Hole repair shares the pacer, so a retry can wait a while for a place."""
    replaced = [False]

    class Pacer:
        def __init__(self):
            self.entries = 0

        @contextlib.asynccontextmanager
        async def slot(self):
            self.entries += 1
            if self.entries == 2:      # the replacement comes in while the retry waits here
                replaced[0] = True
            yield

        def record(self, *a):
            pass

    pacer = Pacer()
    _h, _ok, code, _msg, _w = asyncio.run(bb._run_one_block_async(
        triple("A"), [], lambda t: None, bb.DEFAULT_BLOCK_RETRY, None, None,
        bb.RETRY_BUDGET_S, pacer, replaced=lambda: replaced[0]))
    assert code == bb.REPLACED
    assert attempts.ids == ["A"] and pacer.entries == 2


def test_the_attempt_in_flight_is_not_cut_short(clock, attempts):
    replaced = [False]
    attempts.during = lambda t: replaced.__setitem__(0, True)
    attempts.outcome = lambda t: Result(True)
    assert run_a(lambda: replaced[0])[1] is True


def test_a_replacement_on_the_last_attempt_wins_over_the_spent_budget(clock, attempts):
    start = clock.now
    replaced = [False]

    def during(t):
        if clock.now - start >= bb.DETERMINISTIC_BUDGET_S:
            replaced[0] = True

    attempts.during = during
    _h, _ok, code, _msg, _w = run_a(lambda: replaced[0])
    assert code == bb.REPLACED
    assert len(attempts.ids) == 11


def test_never_replaced_it_still_gives_up_as_before(clock, attempts):
    _h, ok, code, _msg, _w = run_a(lambda: False)
    assert (ok, code) == (False, "CALL_FAILED")
    assert len(attempts.ids) == 11                   # the three-minute budget, unchanged


# ---- the realtime loop (real threads, shrunken timings) ----

@pytest.fixture
def fast(monkeypatch):
    monkeypatch.setattr(bb, "RETRY_BACKOFF_BASE_S", 0.01)
    monkeypatch.setattr(bb, "RETRY_BACKOFF_MAX_S", 0.02)
    monkeypatch.setattr(bb, "DETERMINISTIC_BUDGET_S", 0.5)
    monkeypatch.setattr(bb, "REPLACED_POLL_S", 0.005)
    monkeypatch.setattr(P, "REALTIME_RESTART_WAIT_S", 0)


class Node:
    """The chain node as block tasks see it. A block in `accepts` succeeds once it has failed the
    given number of times; any other block fails as `invalid`. Every attempt is recorded."""

    def __init__(self):
        self.accepts = {}
        self.attempts = []                         # (block id, start, end, ok)
        self.failed = defaultdict(threading.Event)
        self.succeeded = defaultdict(threading.Event)
        self._lock = threading.Lock()

    def accept(self, block_id, after_failures=0):
        with self._lock:
            self.accepts[block_id] = after_failures

    def runs(self, block_id):
        return [a for a in self.attempts if a[0] == block_id]

    def build(self, t, *a):
        node = self

        class Task:
            async def submit_async(self, timeout=None, gate=None):
                start = time.monotonic()
                await asyncio.sleep(0.01)
                with node._lock:
                    fails = node.accepts.get(t["id"])
                    ok = fails is not None and len(node.runs(t["id"])) >= fails
                    node.attempts.append((t["id"], start, time.monotonic(), ok))
                (node.succeeded if ok else node.failed)[t["id"]].set()
                return Result(True) if ok else invalid(t["id"])

        return Task()


@pytest.fixture
def node(monkeypatch, fast):
    n = Node()
    monkeypatch.setattr(bb, "_build_task", n.build)
    return n


class Event:
    def __init__(self, block_id, height=H):
        self.block_id = block_id
        self.block_height = height
        self.block_timestamp = TS


class Sub:
    """Plays `script`: a string announces that block at H, a (block id, height) pair announces it
    at that height, a callable runs first (waiting on the node, say); then the stream ends.
    Records when each block was announced."""

    def __init__(self, script):
        self.script = script
        self.announced = defaultdict(list)

    def listen(self):
        for step in self.script:
            if callable(step):
                step()
            else:
                block_id, height = (step, H) if isinstance(step, str) else step
                self.announced[block_id].append(time.monotonic())
                yield Event(block_id, height)

    def close(self):
        pass


def once(event):
    def wait():
        assert event.wait(5), "the node never saw what the script waits for"
    return wait


class FixedPacer:
    """Holds the realtime limit at `limit`."""

    def __init__(self, limit):
        self.limit = self.max_concurrency = limit

    def set_age(self, age_s):
        pass

    def refresh_interval(self, **k):
        return None

    def describe(self):
        return f"limit {self.limit}"

    @contextlib.asynccontextmanager
    async def slot(self):
        yield

    def record(self, *a):
        pass


class Repair:
    """Stands in for _HoleRepair: records every frontier realtime publishes."""

    def __init__(self):
        self.published = []                        # (when, frontier)

    @property
    def frontier(self):
        return self.published[-1][1] if self.published else None

    @frontier.setter
    def frontier(self, value):
        self.published.append((time.monotonic(), value))


def run_realtime(monkeypatch, script, pacer=None, pipe=None, repair=None):
    sub = Sub(script)
    monkeypatch.setattr(P, "_subscribe", lambda *a: sub)
    pipe = pipe or Pipeline(sources=[{"table_id": SOURCE, "func_id": "demo.f"}], target=TARGET)
    assert pipe._subscribe_and_process(lambda blk: None, 0, pacer=pacer, repair=repair) is False
    return sub


def test_the_replacement_runs_once_the_replaced_block_gives_way(monkeypatch, node):
    node.accept("B")
    sub = run_realtime(monkeypatch, ["A", once(node.failed["A"]), "B"])   # one at a time

    assert [a[0] for a in node.attempts if a[3]] == ["B"]
    assert max(a[2] for a in node.runs("A")) <= min(a[1] for a in node.runs("B")), \
        "with one place, the replacement must not run alongside the older block's attempt"
    after = [a for a in node.runs("A") if a[1] > sub.announced["B"][0]]
    assert len(after) <= 1, "at most the attempt that was already starting"


def test_with_two_places_the_older_block_no_longer_takes_the_pipeline_down(monkeypatch, node):
    node.accept("B")
    run_realtime(monkeypatch, ["A", once(node.failed["A"]), "B", once(node.succeeded["B"])],
                 pacer=FixedPacer(2))
    assert [a[0] for a in node.attempts if a[3]] == ["B"]


def test_the_replacement_failing_still_takes_the_pipeline_down(monkeypatch, node):
    with pytest.raises(bb.BlockBackfillError) as info:
        run_realtime(monkeypatch, ["A", once(node.failed["A"]), "B"])
    assert info.value.height == H
    assert "block B is invalid" in info.value.message


def test_a_flip_back_ends_on_the_block_it_flipped_back_to(monkeypatch, node):
    run_realtime(monkeypatch, ["A", once(node.failed["A"]),
                               "B", once(node.failed["B"]),
                               lambda: node.accept("A"), "A"])

    ok = [a for a in node.attempts if a[3]]
    assert [a[0] for a in ok] == ["A"]
    assert ok[0][1] >= max(a[2] for a in node.runs("B")), "B gave way to the second A"


def test_the_frontier_holds_the_height_while_its_replacement_is_queued(monkeypatch, node):
    """B waits behind newer heights in the queue after A gave way; repair must not take H."""
    newer = [(f"N{k}", H + k) for k in range(1, 6)]
    for block_id, _height in newer:
        node.accept(block_id)
    node.accept("B")
    repair = Repair()
    run_realtime(monkeypatch, ["A", once(node.failed["A"]), *newer, "B", once(node.succeeded["B"])],
                 repair=repair)

    b_starts = min(a[1] for a in node.runs("B"))
    before = [f for when, f in repair.published if when < b_starts and f is not None]
    assert before and max(before) <= H
    assert [a[0] for a in node.attempts if a[0] in ("A", "B") and a[3]] == ["B"]


def test_the_frontier_moves_on_once_the_replacement_was_handed_over(monkeypatch, node):
    """With two places B can finish before A gives way; H must not stay held after that."""
    node.accept("B")
    node.accept("N1")
    repair = Repair()
    run_realtime(monkeypatch, ["A", once(node.failed["A"]), "B", once(node.succeeded["B"]),
                               lambda: time.sleep(0.2), ("N1", H + 1), once(node.succeeded["N1"])],
                 pacer=FixedPacer(2), repair=repair)
    assert repair.frontier > H


def test_a_deferred_height_is_not_taken_for_replaced_by_its_own_event(monkeypatch, node):
    """Deferred heights are read back from chain.block, whose id need not match the event's."""
    monkeypatch.setattr(P, "REALTIME_BACKLOG_MAX", 0)          # every event is deferred
    monkeypatch.setattr(P, "_fetch_block_triples", lambda chain, lo, hi, **k: [triple("C")])
    node.accept("C", after_failures=2)
    pipe = Pipeline(sources=[{"table_id": SOURCE, "func_id": "demo.f"}], target=TARGET)
    pipe._chain_id = "metis"

    run_realtime(monkeypatch, ["B", once(node.succeeded["C"])], pipe=pipe)
    assert [a[3] for a in node.runs("C")] == [False, False, True]


# ---- the announcement record ----

def test_announcements_go_by_order_not_by_block():
    ann = P._Announcements()
    a1 = ann.announce(H)
    b = ann.announce(H)
    a2 = ann.announce(H)                      # A again: a flip back
    assert ann.replaced(H, a1) and ann.replaced(H, b)
    assert not ann.replaced(H, a2)
    assert ann.latest(H) == a2
    assert not ann.replaced(H + 1, a1), "another height says nothing about this one"


def test_a_height_waits_until_its_newest_announcement_is_handed_over():
    ann = P._Announcements()
    a = ann.announce(H)
    ann.handed_over(H, a)
    assert not ann.waiting(H)
    b = ann.announce(H)
    assert ann.waiting(H)
    ann.handed_over(H, a)                     # handing over an older one changes nothing
    assert ann.waiting(H)
    ann.handed_over(H, b)
    assert not ann.waiting(H)
    assert not ann.waiting(H + 1)


def test_a_forgotten_height_reads_as_not_replaced():
    ann = P._Announcements(keep=2)
    first = ann.announce(1)
    ann.announce(1)
    ann.announce(2)
    ann.announce(3)                           # height 1 drops out
    assert ann.latest(1) is None
    assert not ann.replaced(1, first)
    assert not ann.waiting(1)
