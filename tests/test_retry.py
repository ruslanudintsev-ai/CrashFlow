"""Retry policy, failure accounting and exponential backoff."""

from __future__ import annotations

import random

import pytest

from crashflow.models import TaskState
from crashflow.retry import RetryPolicy
from tests.helpers import spec


# ------------------------------------------------------------------- pure policy


def test_raw_delay_grows_exponentially():
    policy = RetryPolicy(base_ms=100, factor=2.0, max_ms=10_000, jitter=0.0)
    assert [policy.raw_delay_ms(a) for a in range(1, 6)] == [100, 200, 400, 800, 1_600]


def test_raw_delay_is_capped():
    policy = RetryPolicy(base_ms=100, factor=2.0, max_ms=500, jitter=0.0)
    assert policy.raw_delay_ms(1) == 100
    assert policy.raw_delay_ms(3) == 400
    assert policy.raw_delay_ms(4) == 500
    assert policy.raw_delay_ms(1_000) == 500


def test_huge_attempt_counts_do_not_overflow():
    policy = RetryPolicy(base_ms=100, factor=2.0, max_ms=60_000, jitter=0.0)
    assert policy.raw_delay_ms(10_000) == 60_000
    assert policy.delay_ms(10_000, random.Random(0)) == 60_000


def test_zero_jitter_is_exact():
    policy = RetryPolicy(base_ms=250, max_ms=10_000, jitter=0.0)
    assert policy.delay_ms(2, random.Random(7)) == 500


def test_jitter_stays_within_bounds():
    policy = RetryPolicy(base_ms=1_000, factor=2.0, max_ms=100_000, jitter=0.2)
    rng = random.Random(11)
    for attempt in range(1, 6):
        raw = policy.raw_delay_ms(attempt)
        for _ in range(200):
            delay = policy.delay_ms(attempt, rng)
            assert raw * 0.8 - 1 <= delay <= raw * 1.2 + 1


def test_jitter_never_exceeds_the_cap():
    policy = RetryPolicy(base_ms=1_000, factor=2.0, max_ms=1_500, jitter=0.9)
    rng = random.Random(3)
    assert all(policy.delay_ms(5, rng) <= 1_500 for _ in range(500))


def test_policy_validation():
    with pytest.raises(ValueError):
        RetryPolicy(base_ms=-1)
    with pytest.raises(ValueError):
        RetryPolicy(factor=0.5)
    with pytest.raises(ValueError):
        RetryPolicy(base_ms=1_000, max_ms=10)
    with pytest.raises(ValueError):
        RetryPolicy(jitter=1.5)


# ---------------------------------------------------------------- store failure


def test_failure_schedules_a_retry_with_backoff(store, clock):
    store.add_task(spec("a", max_attempts=3))
    claim = store.claim("w1")[0]
    assert store.fail("a", claim.fencing_token, "boom") is True
    row = store.get_task("a")
    assert row.state is TaskState.PENDING
    assert row.attempt == 1
    assert row.error == "boom"
    assert row.owner is None
    assert row.fencing_token is None
    # store fixture uses base_ms=100, jitter=0
    assert row.next_run_at == clock.now_ms() + 100


def test_backoff_grows_between_attempts(store, clock):
    store.add_task(spec("a", max_attempts=5))
    delays = []
    for _ in range(3):
        claim = store.claim("w1")[0]
        store.fail("a", claim.fencing_token, "boom")
        delays.append(store.get_task("a").next_run_at - clock.now_ms())
        clock.advance(delays[-1])
    assert delays == [100, 200, 400]


def test_task_is_not_claimable_during_backoff(store, clock):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "boom")
    assert store.claim("w2") == []
    clock.advance(99)
    assert store.claim("w2") == []
    clock.advance(1)
    assert len(store.claim("w2")) == 1


def test_attempts_are_exhausted_into_a_failure(store, clock):
    store.add_task(spec("a", max_attempts=2))
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "first")
    clock.advance(1_000)
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "second")
    row = store.get_task("a")
    assert row.state is TaskState.FAILED
    assert row.attempt == 2
    assert row.error == "second"
    assert row.finished_at is not None
    assert row.fencing_token is None


def test_permanent_failure_skips_the_remaining_attempts(store):
    store.add_task(spec("a", max_attempts=10))
    claim = store.claim("w1")[0]
    assert store.fail("a", claim.fencing_token, "fatal", permanent=True) is True
    row = store.get_task("a")
    assert row.state is TaskState.FAILED
    assert row.attempt == 1


def test_failed_task_is_never_claimed_again(store, clock):
    store.add_task(spec("a", max_attempts=1))
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "boom")
    clock.advance(10_000)
    assert store.claim("w1") == []


def test_dependents_are_blocked_only_on_terminal_failure(store, clock):
    store.add_tasks([spec("a", max_attempts=2), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "transient")
    assert store.get_task("b").state is TaskState.PENDING

    clock.advance(1_000)
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "final")
    assert store.get_task("a").state is TaskState.FAILED
    assert store.get_task("b").state is TaskState.BLOCKED


def test_retry_events_are_logged(store):
    store.add_task(spec("a", max_attempts=1))
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "boom")
    events = {e["event"] for e in store.events(task_id="a")}
    assert {"claimed", "failed"} <= events


def test_lease_expiry_does_not_consume_attempts(store, clock):
    store.add_task(spec("a", max_attempts=1))
    store.claim("w1")
    clock.advance(10_001)
    store.reclaim_expired()
    row = store.get_task("a")
    assert row.attempt == 0
    assert row.reclaims == 1
    assert row.state is TaskState.PENDING
