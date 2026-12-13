"""Cancellation: pending, running, cascading, and interaction with recovery."""

from __future__ import annotations

import pytest

from crashflow.errors import TaskNotFound
from crashflow.models import TaskState
from tests.helpers import spec


def test_cancel_pending_task(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    assert store.cancel("a", reason="operator") == "cancelled"
    row = store.get_task("a")
    assert row.state is TaskState.CANCELLED
    assert row.error == "operator"
    assert row.finished_at is not None
    assert store.get_task("b").state is TaskState.BLOCKED


def test_cancel_running_task_flags_it(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.cancel("a") == "cancel_requested"
    row = store.get_task("a")
    assert row.state is TaskState.RUNNING
    assert row.cancel_requested is True
    # The lease holder can still acknowledge.
    assert store.cancel_running("a", claim.fencing_token) is True
    assert store.get_task("a").state is TaskState.CANCELLED


def test_cancel_unknown_task(store):
    with pytest.raises(TaskNotFound):
        store.cancel("ghost")


def test_cancel_succeeded_task_is_a_noop(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    store.complete("a", claim.fencing_token)
    assert store.cancel("a") == "succeeded"
    assert store.get_task("a").state is TaskState.SUCCEEDED


def test_cancel_blocked_task(store):
    store.add_tasks([spec("a", max_attempts=1), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "boom")
    assert store.get_task("b").state is TaskState.BLOCKED
    assert store.cancel("b") == "cancelled"
    assert store.get_task("b").state is TaskState.CANCELLED


def test_cancel_failed_task(store):
    store.add_task(spec("a", max_attempts=1))
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "boom")
    assert store.cancel("a") == "cancelled"
    assert store.get_task("a").state is TaskState.CANCELLED


def test_cascade_cancels_the_whole_cone(store):
    store.add_tasks(
        [
            spec("a"),
            spec("b", deps=["a"]),
            spec("c", deps=["b"]),
            spec("d", deps=["c"]),
            spec("other"),
        ]
    )
    assert store.cancel("a", cascade=True) == "cancelled"
    for task_id in ("a", "b", "c", "d"):
        assert store.get_task(task_id).state is TaskState.CANCELLED
    assert store.get_task("other").state is TaskState.PENDING


def test_cascade_leaves_finished_dependents_alone(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"]), spec("c", deps=["a", "b"])])
    for expected in ("a", "b"):
        claims = store.claim("w1", limit=1)
        assert claims[0].id == expected
        store.complete(expected, claims[0].fencing_token)
    # c is still waiting on a second dependency that does not exist yet.
    store.add_task(spec("gate"))
    store.add_dependency("c", "gate")

    assert store.cancel("a", cascade=True) == "succeeded"
    assert store.get_task("b").state is TaskState.SUCCEEDED
    assert store.get_task("c").state is TaskState.CANCELLED


def test_cascade_flags_running_dependents(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    store.claim("w1")
    store.complete("a", store.get_task("a").fencing_token)
    running = store.claim("w2")[0]
    assert running.id == "b"
    store.cancel("a", cascade=True)
    assert store.get_task("b").cancel_requested is True


def test_cancelled_task_is_never_claimed(store, clock):
    store.add_task(spec("a"))
    store.cancel("a")
    clock.advance(100_000)
    assert store.claim("w1") == []


def test_cancellation_events_are_logged(store):
    store.add_task(spec("a"))
    store.cancel("a")
    events = [e["event"] for e in store.events(task_id="a")]
    assert "cancelled" in events


def test_requeue_after_cancel(store):
    store.add_task(spec("a"))
    store.cancel("a")
    assert store.requeue("a") == 1
    assert store.get_task("a").state is TaskState.PENDING
    assert len(store.claim("w1")) == 1


def test_cancelling_a_dependency_of_a_running_task_flags_only_downstream(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    first = store.claim("w1")[0]
    store.complete("a", first.fencing_token)
    second = store.claim("w1")[0]
    assert second.id == "b"
    store.cancel("b")
    assert store.cancel_running("b", second.fencing_token) is True
    assert store.is_idle()


def test_a_failing_cancelled_task_is_cancelled_not_requeued(store):
    """A retry would be unclaimable forever: claim() skips cancel-flagged rows."""
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    assert store.cancel("a") == "cancel_requested"
    assert store.fail("a", claim.fencing_token, "boom") is True
    row = store.get_task("a")
    assert row.state is TaskState.CANCELLED
    assert row.attempt == 0, "a cancellation must not consume a retry attempt"
    assert store.get_task("b").state is TaskState.BLOCKED
    assert store.is_idle()
    assert store.verify() == []


def test_releasing_a_cancelled_task_during_shutdown_cancels_it(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    store.cancel("a")
    assert store.release("w1", [("a", claim.fencing_token)]) == 0
    assert store.get_task("a").state is TaskState.CANCELLED
    assert store.is_idle()
    assert store.verify() == []


def test_a_late_result_cannot_resurrect_a_cancelled_task(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    store.cancel("a")
    assert store.complete("a", claim.fencing_token, {"ok": True}) is False
    assert store.get_task("a").state is TaskState.CANCELLED
    assert store.get_task("a").result is None
    assert store.get_task("b").state is TaskState.BLOCKED


def test_verify_detects_a_pending_task_that_can_never_be_claimed(store):
    store.add_task(spec("a"))
    store.db.execute("UPDATE tasks SET cancel_requested = 1 WHERE id = 'a'")
    kinds = {p["kind"] for p in store.verify()}
    assert "pending_with_cancel_flag" in kinds
    # And the task really is unclaimable, which is why the invariant matters.
    assert store.claim("w1") == []
