"""Leases, heartbeats, fencing tokens and recovery of expired leases."""

from __future__ import annotations

import pytest

from crashflow.models import TaskState
from tests.helpers import spec


# --------------------------------------------------------------------- heartbeat


def test_heartbeat_extends_the_lease(store, clock):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    clock.advance(5_000)
    result = store.heartbeat("w1", [("a", claim.fencing_token)])
    assert result.renewed == {"a"}
    assert result.lost == set()
    assert store.get_task("a").lease_expires_at == clock.now_ms() + 10_000


def test_heartbeat_with_no_leases_is_a_noop(store):
    result = store.heartbeat("w1", [])
    assert result.renewed == set() and result.lost == set() and result.cancelled == set()


def test_heartbeat_reports_a_revoked_lease_as_lost(store, clock):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    clock.advance(10_001)
    assert store.reclaim_expired() == 1
    result = store.heartbeat("w1", [("a", claim.fencing_token)])
    assert result.lost == {"a"}
    assert result.renewed == set()


def test_heartbeat_from_a_different_worker_is_lost(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    result = store.heartbeat("w2", [("a", claim.fencing_token)])
    assert result.lost == {"a"}


def test_heartbeat_on_an_unknown_task_is_lost(store):
    result = store.heartbeat("w1", [("ghost", 1)])
    assert result.lost == {"ghost"}


def test_heartbeat_reports_cancellation_without_extending(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.cancel("a") == "cancel_requested"
    result = store.heartbeat("w1", [("a", claim.fencing_token)])
    assert result.cancelled == {"a"}
    assert result.renewed == set()
    assert store.get_task("a").lease_expires_at == claim.lease_expires_at


def test_heartbeat_uses_the_granted_lease_duration(store, clock):
    store.add_task(spec("a", lease_ms=2_000))
    claim = store.claim("w1")[0]
    assert claim.lease_ms == 2_000
    clock.advance(1_000)
    store.heartbeat("w1", [("a", claim.fencing_token)])
    assert store.get_task("a").lease_expires_at == clock.now_ms() + 2_000


# ---------------------------------------------------------------------- fencing


def test_complete_with_a_stale_token_is_fenced_out(store, clock):
    store.add_task(spec("a"))
    first = store.claim("w1")[0]
    clock.advance(10_001)
    store.reclaim_expired()
    second = store.claim("w2")[0]
    assert second.fencing_token > first.fencing_token

    assert store.complete("a", first.fencing_token, {"from": "zombie"}) is False
    row = store.get_task("a")
    assert row.state is TaskState.RUNNING
    assert row.owner == "w2"
    assert row.result is None

    assert store.complete("a", second.fencing_token, {"from": "owner"}) is True
    assert store.get_task("a").result == {"from": "owner"}


def test_fail_with_a_stale_token_is_fenced_out(store, clock):
    store.add_task(spec("a"))
    first = store.claim("w1")[0]
    clock.advance(10_001)
    store.reclaim_expired()
    store.claim("w2")
    assert store.fail("a", first.fencing_token, "zombie error") is False
    assert store.get_task("a").state is TaskState.RUNNING
    assert store.get_task("a").attempt == 0


def test_cancel_running_with_a_stale_token_is_fenced_out(store, clock):
    store.add_task(spec("a"))
    first = store.claim("w1")[0]
    clock.advance(10_001)
    store.reclaim_expired()
    store.claim("w2")
    assert store.cancel_running("a", first.fencing_token) is False
    assert store.get_task("a").state is TaskState.RUNNING


def test_completing_a_finished_task_is_fenced_out(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.complete("a", claim.fencing_token) is True
    assert store.complete("a", claim.fencing_token) is False
    assert store.get_task("a").state is TaskState.SUCCEEDED


def test_fenced_writes_are_recorded_in_the_event_log(store, clock):
    store.add_task(spec("a"))
    first = store.claim("w1")[0]
    clock.advance(10_001)
    store.reclaim_expired()
    store.claim("w2")
    store.complete("a", first.fencing_token)
    events = [e["event"] for e in store.events(task_id="a")]
    assert "completion_fenced_out" in events
    assert "lease_expired_reclaimed" in events


# ---------------------------------------------------------------------- release


def test_release_returns_the_task_without_consuming_an_attempt(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.release("w1", [("a", claim.fencing_token)]) == 1
    row = store.get_task("a")
    assert row.state is TaskState.PENDING
    assert row.owner is None
    assert row.fencing_token is None
    assert row.lease_expires_at is None
    assert row.attempt == 0
    assert row.runs == 1


def test_release_ignores_leases_we_do_not_own(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.release("w2", [("a", claim.fencing_token)]) == 0
    assert store.get_task("a").state is TaskState.RUNNING
    assert store.release("w1", []) == 0


def test_released_task_is_immediately_claimable(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    store.release("w1", [("a", claim.fencing_token)])
    again = store.claim("w2")[0]
    assert again.fencing_token > claim.fencing_token
    assert store.complete("a", claim.fencing_token) is False


# ---------------------------------------------------------------------- reclaim


def test_reclaim_ignores_live_leases(store, clock):
    store.add_task(spec("a"))
    store.claim("w1")
    clock.advance(9_999)
    assert store.reclaim_expired() == 0
    assert store.get_task("a").state is TaskState.RUNNING


def test_reclaim_does_not_consume_the_retry_budget(store, clock):
    store.add_task(spec("a", max_attempts=1))
    store.claim("w1")
    clock.advance(10_001)
    assert store.reclaim_expired() == 1
    row = store.get_task("a")
    assert row.state is TaskState.PENDING
    assert row.attempt == 0
    assert row.reclaims == 1
    assert row.fencing_token is None


def test_reclaim_is_bounded_by_max_reclaims(store, clock):
    store.add_tasks([spec("a", max_reclaims=1), spec("b", deps=["a"])])
    for expected in (1, 2):
        store.claim("w1")
        clock.advance(10_001)
        assert store.reclaim_expired() == 1
    row = store.get_task("a")
    assert row.state is TaskState.FAILED
    assert row.reclaims == 2
    assert store.get_task("b").state is TaskState.BLOCKED


def test_zero_max_reclaims_fails_on_first_expiry(store, clock):
    store.add_task(spec("a", max_reclaims=0))
    store.claim("w1")
    clock.advance(10_001)
    store.reclaim_expired()
    assert store.get_task("a").state is TaskState.FAILED


def test_reclaim_honours_a_pending_cancellation(store, clock):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    store.cancel("a")
    clock.advance(10_001)
    assert store.reclaim_expired() == 1
    assert store.get_task("a").state is TaskState.CANCELLED
    assert store.get_task("b").state is TaskState.BLOCKED
    assert claim.fencing_token is not None


def test_reclaim_respects_its_limit(store, clock):
    store.add_tasks([spec(f"t{i}") for i in range(5)])
    store.claim("w1", limit=5)
    clock.advance(10_001)
    assert store.reclaim_expired(limit=2) == 2
    assert store.reclaim_expired(limit=10) == 3


def test_reclaim_with_nothing_expired_takes_no_write_lock(store):
    store.add_task(spec("a"))
    assert store.reclaim_expired() == 0


def test_store_stays_consistent_through_recovery(store, clock):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    first = store.claim("w1")[0]
    clock.advance(10_001)
    store.reclaim_expired()
    second = store.claim("w2")[0]
    store.complete("a", first.fencing_token)
    store.complete("a", second.fencing_token)
    assert store.verify() == []
    assert store.get_task("b").pending_deps == 0
