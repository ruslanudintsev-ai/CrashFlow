"""Dependency semantics: ordering, failure propagation and counter invariants."""

from __future__ import annotations

import pytest

from crashflow.models import TaskState
from tests.helpers import spec


def _run_one(store, worker_id: str = "w1") -> str:
    claims = store.claim(worker_id, limit=1)
    assert claims, "expected a claimable task"
    store.complete(claims[0].id, claims[0].fencing_token)
    return claims[0].id


def _make_dead(store, state: str, task_id: str = "dead") -> None:
    """Put ``task_id`` into one of the dead states: failed, cancelled, blocked."""
    if state == "failed":
        store.add_task(spec(task_id, max_attempts=1))
        claim = store.claim("w1")[0]
        store.fail(task_id, claim.fencing_token, "boom")
    elif state == "cancelled":
        store.add_task(spec(task_id))
        assert store.cancel(task_id) == "cancelled"
    elif state == "blocked":
        store.add_tasks(
            [spec("dead_root", max_attempts=1), spec(task_id, deps=["dead_root"])]
        )
        claim = store.claim("w1", limit=1)[0]
        assert claim.id == "dead_root"
        store.fail("dead_root", claim.fencing_token, "boom")
    else:  # pragma: no cover
        raise AssertionError(state)
    assert store.get_task(task_id).state is TaskState(state)


def test_chain_executes_in_dependency_order(store):
    store.add_tasks([spec("c", deps=["b"]), spec("b", deps=["a"]), spec("a")])
    assert _run_one(store) == "a"
    assert _run_one(store) == "b"
    assert _run_one(store) == "c"
    assert store.is_idle()


def test_join_waits_for_every_branch(store):
    store.add_tasks(
        [spec("root"), spec("left", deps=["root"]), spec("right", deps=["root"]),
         spec("join", deps=["left", "right"])]
    )
    order = []
    while not store.is_idle():
        order.append(_run_one(store))
    assert order[0] == "root"
    assert order[-1] == "join"
    assert set(order[1:-1]) == {"left", "right"}


def test_fan_out_then_fan_in(store):
    specs = [spec("root")]
    specs += [spec(f"mid{i}", deps=["root"]) for i in range(5)]
    specs += [spec("sink", deps=[f"mid{i}" for i in range(5)])]
    store.add_tasks(specs)
    seen = []
    while not store.is_idle():
        seen.append(_run_one(store))
    assert seen[0] == "root"
    assert seen[-1] == "sink"
    assert len(seen) == 7


def test_failure_blocks_the_whole_downstream_cone(store):
    store.add_tasks(
        [
            spec("a", max_attempts=1),
            spec("b", deps=["a"]),
            spec("c", deps=["b"]),
            spec("d", deps=["c"]),
            spec("unrelated"),
        ]
    )
    claim = store.claim("w1", limit=1)[0]
    assert claim.id == "a"
    store.fail("a", claim.fencing_token, "boom")
    for task_id in ("b", "c", "d"):
        assert store.get_task(task_id).state is TaskState.BLOCKED
        assert "a" in (store.get_task(task_id).error or "")
    assert store.get_task("unrelated").state is TaskState.PENDING


def test_blocked_tasks_are_never_claimed(store, clock):
    store.add_tasks([spec("a", max_attempts=1), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "boom")
    clock.advance(10_000)
    assert store.claim("w1") == []
    assert store.is_idle()


def test_cancelling_a_dependency_blocks_dependents(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    assert store.cancel("a") == "cancelled"
    assert store.get_task("a").state is TaskState.CANCELLED
    assert store.get_task("b").state is TaskState.BLOCKED


def test_requeue_resets_the_downstream_cone_and_recomputes_counters(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"]), spec("c", deps=["b"])])
    while not store.is_idle():
        _run_one(store)
    assert store.get_task("c").state is TaskState.SUCCEEDED

    assert store.requeue("a") == 3
    for task_id in ("a", "b", "c"):
        assert store.get_task(task_id).state is TaskState.PENDING
    assert store.get_task("b").pending_deps == 1
    assert store.get_task("c").pending_deps == 1
    assert store.verify() == []

    while not store.is_idle():
        _run_one(store)
    assert store.counts()["succeeded"] == 3


def test_requeue_of_a_failed_task_clears_its_error(store):
    store.add_task(spec("a", max_attempts=1))
    claim = store.claim("w1")[0]
    store.fail("a", claim.fencing_token, "boom")
    store.requeue("a")
    row = store.get_task("a")
    assert row.state is TaskState.PENDING
    assert row.attempt == 0
    assert row.error is None
    assert row.finished_at is None


def test_verify_is_clean_after_a_normal_run(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"]), spec("c", deps=["a", "b"])])
    while not store.is_idle():
        _run_one(store)
    assert store.verify() == []


def test_verify_detects_pending_deps_drift(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    store.db.execute("UPDATE tasks SET pending_deps = 0 WHERE id = 'b'")
    problems = store.verify()
    assert any(p["kind"] == "pending_deps_drift" and p["task_id"] == "b" for p in problems)


def test_verify_detects_a_dangling_dependency(store):
    store.add_task(spec("a"))
    store.db.execute("INSERT INTO task_deps(task_id, depends_on_id) VALUES ('a', 'ghost')")
    problems = store.verify()
    assert any(p["kind"] == "dangling_dependency" for p in problems)


def test_verify_detects_running_without_a_lease(store):
    store.add_task(spec("a"))
    store.claim("w1")
    store.db.execute("UPDATE tasks SET lease_expires_at = NULL WHERE id = 'a'")
    problems = store.verify()
    assert any(p["kind"] == "running_without_lease" for p in problems)


def test_verify_detects_a_stale_token_on_a_terminal_task(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    store.complete("a", claim.fencing_token)
    store.db.execute("UPDATE tasks SET fencing_token = 99 WHERE id = 'a'")
    problems = store.verify()
    assert any(p["kind"] == "stale_fencing_token" for p in problems)


def test_verify_detects_a_cycle_injected_behind_the_store(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    store.db.execute("INSERT INTO task_deps(task_id, depends_on_id) VALUES ('a', 'b')")
    problems = store.verify()
    assert any(p["kind"] == "cycle" for p in problems)


def test_verify_detects_a_task_that_ran_with_an_unmet_dependency(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    # Force the invariant violation: b is marked done while a is still pending.
    store.db.execute("UPDATE tasks SET state = 'succeeded' WHERE id = 'b'")
    problems = store.verify()
    assert any(p["kind"] == "ran_with_unmet_dependency" for p in problems)


# ------------------------------------------- tasks born on a dead dependency


@pytest.mark.parametrize("dead_state", ["failed", "cancelled", "blocked"])
def test_a_new_task_depending_on_a_dead_task_is_born_blocked(store, clock, dead_state):
    _make_dead(store, dead_state)
    store.add_task(spec("late", deps=["dead"]))
    row = store.get_task("late")
    assert row.state is TaskState.BLOCKED
    assert "dead" in row.error and dead_state in row.error
    assert row.finished_at is not None
    clock.advance(10_000)
    assert "late" not in [c.id for c in store.claim("w2")]
    assert store.is_idle()
    assert store.verify() == []
    assert any(e["event"] == "blocked" for e in store.events(task_id="late"))


def test_a_same_batch_chain_on_top_of_a_dead_task_is_born_blocked(store):
    _make_dead(store, "failed")
    store.add_tasks([spec("b", deps=["dead"]), spec("c", deps=["b"]), spec("ok")])
    assert store.get_task("b").state is TaskState.BLOCKED
    assert store.get_task("c").state is TaskState.BLOCKED
    assert "b" in store.get_task("c").error
    assert store.get_task("ok").state is TaskState.PENDING
    assert [c.id for c in store.claim("w2")] == ["ok"]
    assert store.verify() == []


@pytest.mark.parametrize("dead_state", ["failed", "cancelled", "blocked"])
def test_add_dependency_on_a_dead_task_blocks_the_task_and_its_dependents(
    store, dead_state
):
    _make_dead(store, dead_state)
    store.add_tasks([spec("p"), spec("q", deps=["p"])])
    store.add_dependency("p", "dead")
    for task_id in ("p", "q"):
        assert store.get_task(task_id).state is TaskState.BLOCKED
    assert store.claim("w2") == []
    assert store.is_idle()
    assert store.verify() == []


def test_add_dependency_on_a_succeeded_task_leaves_the_task_runnable(store):
    store.add_tasks([spec("done"), spec("t")])
    claim = store.claim("w1", limit=1)[0]
    assert claim.id == "done"
    store.complete("done", claim.fencing_token, {"ok": True})
    store.add_dependency("t", "done")
    assert store.get_task("t").state is TaskState.PENDING
    assert store.get_task("t").pending_deps == 0
    assert [c.id for c in store.claim("w1")] == ["t"]
    assert store.verify() == []


def test_requeue_keeps_a_task_blocked_while_its_dependency_is_still_failed(store):
    store.add_tasks([spec("a", max_attempts=1), spec("b", deps=["a"]), spec("c", deps=["b"])])
    claim = store.claim("w1", limit=1)[0]
    store.fail("a", claim.fencing_token, "boom")
    assert store.get_task("b").state is TaskState.BLOCKED

    assert store.requeue("b") == 2
    assert store.get_task("b").state is TaskState.BLOCKED
    assert store.get_task("c").state is TaskState.BLOCKED
    assert store.claim("w2") == []
    assert store.is_idle()
    assert store.verify() == []

    assert store.requeue("a") == 3
    for task_id in ("a", "b", "c"):
        assert store.get_task(task_id).state is TaskState.PENDING
    assert store.verify() == []
    assert [c.id for c in store.claim("w2")] == ["a"]


def test_verify_detects_a_pending_task_with_a_dead_dependency(store):
    store.add_tasks([spec("a", max_attempts=1), spec("b", deps=["a"])])
    claim = store.claim("w1", limit=1)[0]
    store.fail("a", claim.fencing_token, "boom")
    # Force the violation behind the store's back: b is pending, a is failed.
    store.db.execute(
        "UPDATE tasks SET state = 'pending', pending_deps = 1, error = NULL,"
        " finished_at = NULL WHERE id = 'b'"
    )
    problems = store.verify()
    assert any(
        p["kind"] == "pending_with_dead_dependency"
        and p["task_id"] == "b"
        and p["depends_on"] == "a"
        and p["dep_state"] == "failed"
        for p in problems
    )
