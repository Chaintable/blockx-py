"""Retry schedule of the per-block runner (blockx/_block_backfill.py).

Covers the fix for "a height that fails for a few seconds kills the whole instance": the old
schedule was `for _ in range(retry + 1)` with **no sleep at all**, so all four attempts landed
inside the same second and could only ever survive a failure that had already stopped happening.
Now the batch path backs off between its `retry` attempts and the realtime path keeps retrying for
RETRY_BUDGET_S of wall clock.

Time is faked throughout (a real run of these would take 15 minutes): `_block_backfill` does
`import time` and calls `time.monotonic()` / `time.sleep()` through the module, so swapping that
one attribute is enough for the sync path; the async path additionally needs `asyncio.sleep`.

test/ is in .gitignore, this file does not go into git.
"""

import asyncio

import pytest

from blockx import _block_backfill as bb


class FakeClock:
    """Stands in for the `time` module inside _block_backfill: sleeping advances a counter instead
    of the wall clock, and records what was slept so the schedule can be asserted."""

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

    async def _fake_async_sleep(seconds):
        c.sleep(seconds)

    monkeypatch.setattr(bb.asyncio, "sleep", _fake_async_sleep)
    return c


class FakeResult:
    def __init__(self, success, failure_code=""):
        self.task_result = type("TR", (), {"success": success, "failure_code": failure_code})()
        self.handler_result = {"written_rows": 7} if success else None


class FakeTask:
    """Fails `fail_times` times, then succeeds. Counts submissions so "how many attempts" can be
    asserted independently of the sleeps."""

    def __init__(self, counter, fail_times):
        self.counter = counter
        self.fail_times = fail_times

    def submit(self, timeout=None):
        self.counter[0] += 1
        if self.counter[0] <= self.fail_times:
            return FakeResult(False, "CALL_FAILED")
        return FakeResult(True)

    async def submit_async(self, timeout=None, gate=None):
        return self.submit(timeout=timeout)


@pytest.fixture
def submissions(monkeypatch):
    """Replace task building so no network is involved; returns the [count] the tasks increment."""
    counter = [0]
    state = {"fail_times": 0}

    def _build(triple, trigger_sources, make_handler):
        return FakeTask(counter, state["fail_times"])

    monkeypatch.setattr(bb, "_build_task", _build)
    counter.append(state)          # counter[1] = the knob, so a test can set fail_times
    return counter


TRIPLE = {"id": "0xabc", "height": 12345, "timestamp": "2026-09-10T00:00:00Z"}


# ---- the schedule itself ----

def test_count_mode_backs_off_between_attempts(clock):
    """Batch/catch-up path: the old attempt count is kept, but the attempts are now spread out."""
    assert list(bb._retry_delays(retry=3, budget_s=None)) == [0, 1, 2, 4]


def test_count_mode_retry_zero_is_a_single_attempt(clock):
    assert list(bb._retry_delays(retry=0, budget_s=None)) == [0]


def test_budget_mode_keeps_going_until_the_budget_runs_out(clock):
    """Realtime path: attempts are however many fit in the budget, and the wait is capped so the
    budget cannot be burned by one enormous sleep."""
    delays = []
    for d in bb._retry_delays(retry=3, budget_s=bb.RETRY_BUDGET_S):
        delays.append(d)
        clock.sleep(d)

    assert delays[:6] == [0, 1, 2, 4, 8, 16]
    assert max(delays) == bb.RETRY_BACKOFF_MAX_S
    assert len(delays) > bb.DEFAULT_BLOCK_RETRY + 1      # far more attempts than the count mode
    total = sum(delays)
    assert bb.RETRY_BUDGET_S <= total < bb.RETRY_BUDGET_S + bb.RETRY_BACKOFF_MAX_S


# ---- the sync runner (realtime) ----

def test_realtime_survives_an_upstream_that_is_seconds_behind(clock, submissions):
    """The case this whole change is about: the height fails for ~10s while an upstream catches
    up, and used to die because all the retries were spent inside the first second."""
    submissions[1]["fail_times"] = 4        # fails at t=0s, 1s, 3s, 7s; succeeds at t=15s

    height, ok, code, msg, written = bb._run_one_block(
        TRIPLE, [], lambda blk: None, retry=bb.DEFAULT_BLOCK_RETRY, timeout=None,
        budget_s=bb.RETRY_BUDGET_S)

    assert (ok, height, written) == (True, 12345, 7)
    assert (code, msg) == (None, "")
    assert clock.slept == [1, 2, 4, 8]
    assert submissions[0] == 5


def test_realtime_gives_up_only_after_the_full_budget(clock, submissions):
    submissions[1]["fail_times"] = 10**9     # never succeeds

    height, ok, code, msg, _written = bb._run_one_block(
        TRIPLE, [], lambda blk: None, retry=bb.DEFAULT_BLOCK_RETRY, timeout=None,
        budget_s=bb.RETRY_BUDGET_S)

    assert (ok, height, code) == (False, 12345, "CALL_FAILED")
    assert sum(clock.slept) >= bb.RETRY_BUDGET_S
    assert submissions[0] > bb.DEFAULT_BLOCK_RETRY + 1


def test_run_one_block_raises_after_the_budget(clock, submissions):
    """update relies on this raise: realtime exits, the scheduler restarts it, and catch-up refills
    the height as a hole. Swallowing it would leave a permanent gap in `_height`."""
    submissions[1]["fail_times"] = 10**9

    with pytest.raises(bb.BlockBackfillError) as excinfo:
        bb.run_one_block(TRIPLE, [], lambda blk: None)

    assert excinfo.value.height == 12345
    assert excinfo.value.code == "CALL_FAILED"
    assert sum(clock.slept) >= bb.RETRY_BUDGET_S


def test_transient_failure_costs_nothing_when_the_first_attempt_works(clock, submissions):
    submissions[1]["fail_times"] = 0

    height, ok, _code, _msg, written = bb._run_one_block(
        TRIPLE, [], lambda blk: None, retry=bb.DEFAULT_BLOCK_RETRY, timeout=None,
        budget_s=bb.RETRY_BUDGET_S)

    assert (ok, height, written) == (True, 12345, 7)
    assert clock.slept == []
    assert submissions[0] == 1


# ---- the async runner (batch / catch-up) ----

def test_batch_path_stays_on_the_attempt_count(clock, submissions):
    """No budget passed -> the catch-up path still gives up after `retry` extra attempts; it just
    waits 1s/2s/4s in between now instead of hammering."""
    submissions[1]["fail_times"] = 10**9

    height, ok, code, _msg, _written = asyncio.run(
        bb._run_one_block_async(TRIPLE, [], lambda blk: None,
                                retry=bb.DEFAULT_BLOCK_RETRY, timeout=None, gate=None))

    assert (ok, height, code) == (False, 12345, "CALL_FAILED")
    assert clock.slept == [1, 2, 4]
    assert submissions[0] == bb.DEFAULT_BLOCK_RETRY + 1


def test_batch_path_recovers_within_its_attempts(clock, submissions):
    submissions[1]["fail_times"] = 2

    _height, ok, _code, _msg, written = asyncio.run(
        bb._run_one_block_async(TRIPLE, [], lambda blk: None,
                                retry=bb.DEFAULT_BLOCK_RETRY, timeout=None, gate=None))

    assert (ok, written) == (True, 7)
    assert clock.slept == [1, 2]


def test_run_blocks_still_fails_fast(clock, submissions):
    """The batch entry point is unchanged in character: one height still failing after its
    attempts aborts the batch."""
    submissions[1]["fail_times"] = 10**9
    triples = [dict(TRIPLE, height=h) for h in (100, 101, 102)]

    with pytest.raises(bb.BlockBackfillError):
        bb.run_blocks(triples, [], lambda blk: None)


def test_run_blocks_takes_a_budget(clock, submissions):
    """update's catch-up passes one: after a restart its range sits right behind the chain head,
    so it meets the same briefly-behind upstream the realtime phase does."""
    submissions[1]["fail_times"] = 4
    triples = [dict(TRIPLE, height=h) for h in (100, 101)]

    done, failures, _written = bb.run_blocks(triples, [], lambda blk: None,
                                             budget_s=bb.RETRY_BUDGET_S)

    assert (done, failures) == (2, [])
    assert clock.slept == [1, 2, 4, 8]        # only the first block had to retry
    assert submissions[0] == 6                # 5 attempts on block 100, 1 on block 101


def test_only_the_first_failing_block_spends_the_budget(clock, submissions):
    """fail_fast stops the batch at the first block that runs out, so the cost is one budget per
    run -- not one per block, which for a 300-block batch would be days."""
    submissions[1]["fail_times"] = 10**9
    triples = [dict(TRIPLE, height=h) for h in (100, 101, 102)]

    with pytest.raises(bb.BlockBackfillError) as excinfo:
        bb.run_blocks(triples, [], lambda blk: None, budget_s=bb.RETRY_BUDGET_S)

    assert excinfo.value.height == 100
    assert sum(clock.slept) < 2 * bb.RETRY_BUDGET_S


# ---- who asks for the budget ----

def test_catch_up_asks_for_the_budget_and_backfill_does_not(monkeypatch):
    """The split that matters: update's catch-up wants to outlast a slow upstream, backfill's
    tail sweep deliberately does not retry much on the spot (it re-runs the whole set later)."""
    from blockx import _pipeline as P

    seen = []
    monkeypatch.setattr(P, "run_blocks", lambda *a, **kw: (seen.append(kw), (len(a[0]), [], 0))[1])
    monkeypatch.setattr(P, "_covered_intervals", lambda _t: [])
    monkeypatch.setattr(P, "_start_height", lambda _n: 0)
    monkeypatch.setattr(P, "_fetch_block_triples",
                        lambda _c, lo, hi: [{"id": "b", "height": h, "timestamp": ""}
                                            for h in range(lo, hi + 1)])
    monkeypatch.setattr(P, "RESCAN_S", 0)

    pipe = P.Pipeline(sources=[{"table_id": "chain.event.eth"}], target="t.tt.eth")
    pipe._ready_height = lambda: 5
    pipe._catch_up("eth", [], lambda _blk: None)

    assert seen, "catch-up submitted nothing"
    assert seen[0]["budget_s"] == bb.RETRY_BUDGET_S

    # backfill's two call sites hand it retry=0 / fail_fast=False and no budget
    import inspect
    src = inspect.getsource(P.Pipeline.backfill)
    assert "budget_s" not in src


# ---- logging ----

def test_short_waits_stay_quiet_and_long_ones_report(clock, submissions, capsys):
    """A 15 minute budget with no output looks exactly like a hang, but the common few-second
    recovery should not print anything alarming either."""
    submissions[1]["fail_times"] = 5

    bb._run_one_block(TRIPLE, [], lambda blk: None, retry=bb.DEFAULT_BLOCK_RETRY,
                      timeout=None, budget_s=bb.RETRY_BUDGET_S)

    lines = [ln for ln in capsys.readouterr().out.splitlines() if ln.strip()]
    assert len(lines) == 3                      # the 1s and 2s waits are silent, 4s/8s/16s are not
    assert "12,345" in lines[0]
    assert "CALL_FAILED" in lines[0]
    assert "15 minutes" in lines[0]


def test_count_mode_does_not_claim_a_15_minute_budget(clock, submissions, capsys):
    """Regression: this line used to state the budget unconditionally, so a caller on the
    attempt-count path read "giving up after 15 minutes" and watched it give up 7 seconds later
    -- read during an incident, that makes the wrong thing look like the broken thing."""
    submissions[1]["fail_times"] = 10**9

    bb._run_one_block(TRIPLE, [], lambda blk: None, retry=bb.DEFAULT_BLOCK_RETRY,
                      timeout=None, budget_s=None)

    lines = [ln for ln in capsys.readouterr().out.splitlines() if ln.strip()]
    assert len(lines) == 1                      # only the 4s wait is loud enough to report
    assert "15 minutes" not in lines[0]
    assert "1 attempt left" in lines[0]          # and it is the truth: it dies right after


def test_build_task_sends_the_triples_id_as_a_plain_string():
    """Regression: _build_task used to pass the whole `triple` dict as BlockCallConfig's
    block_id -- BlockCallConfig.__init__'s `getattr(block_id, "id", block_id)` was written for
    the old Block *object* (a `.id` attribute), not a dict with an "id" *key*, so it silently
    fell through and wired blockId as {"id": ..., "height": ..., "timestamp": ...} instead of
    the id string. The server rejected it three layers away, and Pipeline.update() retried the
    same height forever. block_id must come out as exactly the id string."""
    task = bb._build_task(TRIPLE, [], lambda blk: None)
    assert task.call_config.block_id == "0xabc"
    assert task.call_config.to_dict()["blockId"] == "0xabc"
