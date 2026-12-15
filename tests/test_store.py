"""Store basics: submission, dedupe, validation, atomic claiming."""

from __future__ import annotations

import threading

import pytest

from crashflow.errors import CycleDetected, DuplicateTask, InvalidTask, TaskNotFound
from crashflow.models import TaskSpec, TaskState
from tests.helpers import spec

# ------------------------------------------------------------------- submission


def test_add_and_read_back(store):
    assert store.add_task(spec("a", "compute", payload={"iterations": 3})) is True
    task = store.get_task("a")
    assert task.type == "compute"
    assert task.payload == {"iterations": 3}
    assert task.state is TaskState.PENDING
    assert task.idempotency_key == "task:a"
    assert task.attempt == 0
    assert task.runs == 0


def test_add_batch_counts_only_new_rows(store):
    specs = [spec("a"), spec("b", deps=["a"]), spec("c", deps=["a", "b"])]
    assert store.add_tasks(specs) == 3
    assert store.add_tasks(specs) == 0
    assert store.counts()["total"] == 3


def test_resubmitting_identical_task_is_a_noop(store):
    original = spec("a", "compute", payload={"x": 1}, priority=3)
    assert store.add_task(original) is True
    assert store.add_task(original) is False
    assert store.counts()["total"] == 1


def test_resubmitting_different_definition_conflicts(store):
    store.add_tasks([spec("a", "noop"), spec("b")])
    with pytest.raises(DuplicateTask):
        store.add_task(spec("a", "compute"))
    with pytest.raises(DuplicateTask):
        store.add_task(spec("a", "noop", priority=9))
    with pytest.raises(DuplicateTask):
        store.add_task(spec("a", "noop", deps=["b"]))


def test_duplicate_id_inside_one_batch_is_rejected(store):
    with pytest.raises(DuplicateTask):
        store.add_tasks([spec("a"), spec("a")])


def test_unknown_dependency_is_rejected(store):
    with pytest.raises(InvalidTask):
        store.add_task(spec("a", deps=["ghost"]))


def test_unknown_dependency_inside_batch_is_accepted(store):
    assert store.add_tasks([spec("a", deps=["b"]), spec("b")]) == 2


def test_self_dependency_is_a_cycle(store):
    with pytest.raises(CycleDetected):
        store.add_task(spec("a", deps=["a"]))


def test_cycle_inside_a_batch_is_rejected(store):
    with pytest.raises(CycleDetected) as excinfo:
        store.add_tasks([spec("a", deps=["c"]), spec("b", deps=["a"]), spec("c", deps=["b"])])
    assert set(excinfo.value.cycle) == {"a", "b", "c"}


def test_cycle_across_existing_tasks_is_rejected(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    with pytest.raises(CycleDetected):
        store.add_tasks([TaskSpec(id="a", type="noop", deps=("b",))])


def test_add_dependency_rejects_a_cycle(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"]), spec("c", deps=["b"])])
    with pytest.raises(CycleDetected):
        store.add_dependency("a", "c")
    with pytest.raises(CycleDetected):
        store.add_dependency("a", "a")


def test_add_dependency_updates_pending_deps(store):
    store.add_tasks([spec("a"), spec("b")])
    store.add_dependency("b", "a")
    assert store.get_task("b").pending_deps == 1
    assert store.get_task("b").deps == ("a",)


def test_add_dependency_requires_existing_tasks(store):
    store.add_task(spec("a"))
    with pytest.raises(TaskNotFound):
        store.add_dependency("a", "ghost")


def test_add_dependency_rejects_a_task_that_is_not_pending(store):
    store.add_tasks([spec("done"), spec("later")])
    claim = store.claim("w1", limit=1)[0]
    assert claim.id == "done"
    store.complete("done", claim.fencing_token)
    with pytest.raises(InvalidTask):
        store.add_dependency("done", "later")

    store.cancel("later")
    store.add_task(spec("live"))
    claim = store.claim("w1", limit=1)[0]
    assert claim.id == "live"
    with pytest.raises(InvalidTask):
        store.add_dependency("live", "done")
    assert store.verify() == []


def test_idempotency_key_collision_across_tasks_is_rejected(store):
    store.add_task(TaskSpec(id="a", type="noop", idempotency_key="shared"))
    with pytest.raises(DuplicateTask):
        store.add_task(TaskSpec(id="b", type="noop", idempotency_key="shared"))


def test_idempotency_key_collision_inside_a_batch_is_rejected(store):
    with pytest.raises(DuplicateTask):
        store.add_tasks(
            [
                TaskSpec(id="a", type="noop", idempotency_key="shared"),
                TaskSpec(id="b", type="noop", idempotency_key="shared"),
            ]
        )


def test_pending_deps_counts_only_unmet_dependencies(store):
    store.add_tasks([spec("a"), spec("b")])
    claim = store.claim("w1")[0]
    assert store.complete("a", claim.fencing_token) is True
    store.add_task(spec("c", deps=["a", "b"]))
    assert store.get_task("c").pending_deps == 1


def test_invalid_specs_are_rejected():
    with pytest.raises(ValueError):
        TaskSpec(id="", type="noop")
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="")
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", max_attempts=0)
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", lease_ms=0)


@pytest.mark.parametrize("payload", [5, [1, 2], "text", ("a", 1)])
def test_task_spec_rejects_a_payload_that_is_not_an_object(payload):
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", payload=payload)


def test_task_spec_rejects_malformed_deps_and_type():
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", deps="bc")
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", deps=("a", ""))
    with pytest.raises(ValueError):
        TaskSpec(id="a", type=5)


def test_task_spec_rejects_non_integer_limits():
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", max_attempts="3")
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", max_reclaims="10")
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", lease_ms="500")
    with pytest.raises(ValueError):
        TaskSpec(id="a", type="noop", timeout_ms="500")


@pytest.mark.parametrize(
    "raw",
    [
        "[]",
        '"text"',
        '{"type": "noop"}',
        '{"id": "a"}',
        '{"id": "a", "type": "noop", "payload": [1, 2]}',
        '{"id": "a", "type": "noop", "deps": "bc"}',
        '{"id": "a", "type": "noop", "priority": "high"}',
        "not json",
    ],
)
def test_from_json_reports_a_malformed_spec_as_a_value_error(raw):
    with pytest.raises(ValueError):
        TaskSpec.from_json(raw)


def test_spec_json_roundtrip():
    original = TaskSpec(
        id="a",
        type="external",
        payload={"operation": "credit"},
        deps=("x", "y"),
        priority=4,
        max_attempts=5,
        max_reclaims=7,
        lease_ms=1234,
        timeout_ms=4321,
        idempotency_key="k",
        delay_ms=99,
    )
    restored = TaskSpec.from_json(original.to_json())
    assert restored == original


# ---------------------------------------------------------------------- claiming


def test_claim_respects_pending_deps(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    claims = store.claim("w1", limit=10)
    assert [c.id for c in claims] == ["a"]
    assert store.get_task("b").state is TaskState.PENDING


def test_claim_marks_running_with_lease(store, clock):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    row = store.get_task("a")
    assert row.state is TaskState.RUNNING
    assert row.owner == "w1"
    assert row.fencing_token == claim.fencing_token
    assert row.lease_expires_at == clock.now_ms() + 10_000
    assert row.runs == 1


def test_claim_respects_delay(store, clock):
    store.add_task(spec("a", delay_ms=5_000))
    assert store.claim("w1") == []
    clock.advance(4_999)
    assert store.claim("w1") == []
    clock.advance(1)
    assert len(store.claim("w1")) == 1


def test_claim_filters_by_type(store):
    store.add_tasks([spec("a", "noop"), spec("b", "compute")])
    assert [c.id for c in store.claim("w1", types=["compute"])] == ["b"]


def test_claim_limit_and_empty_result(store):
    assert store.claim("w1", limit=5) == []
    store.add_tasks([spec(f"t{i}") for i in range(5)])
    assert len(store.claim("w1", limit=3)) == 3
    assert len(store.claim("w1", limit=10)) == 2
    assert store.claim("w1", limit=10) == []
    assert store.claim("w1", limit=0) == []


def test_fencing_tokens_are_unique_and_increasing(store):
    store.add_tasks([spec(f"t{i}") for i in range(4)])
    tokens = [c.fencing_token for c in store.claim("w1", limit=4)]
    assert len(set(tokens)) == 4
    assert tokens == sorted(tokens)
    store.add_task(spec("later"))
    assert store.claim("w1")[0].fencing_token > max(tokens)


def test_claim_is_atomic_across_threads(db_path):
    """Twenty threads race for one task; exactly one must win."""
    from crashflow.clock import ManualClock
    from crashflow.db import Database
    from crashflow.store import TaskStore

    database = Database(db_path, busy_timeout_ms=10_000)
    database.initialize()
    store = TaskStore(database, clock=ManualClock(), default_lease_ms=10_000)
    store.add_task(spec("only"))

    barrier = threading.Barrier(20)
    results: list[list[str]] = []
    lock = threading.Lock()

    def race(index: int) -> None:
        local_store = TaskStore(database, clock=ManualClock(), default_lease_ms=10_000)
        barrier.wait()
        claims = local_store.claim(f"w{index}", limit=4)
        with lock:
            results.append([c.id for c in claims])

    threads = [threading.Thread(target=race, args=(i,)) for i in range(20)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    winners = [task_id for batch in results for task_id in batch]
    assert winners == ["only"]
    assert store.get_task("only").runs == 1
    database.close()


def test_claim_skips_tasks_flagged_for_cancellation(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.cancel("a") == "cancel_requested"
    assert store.claim("w2") == []
    assert store.cancel_running("a", claim.fencing_token) is True
    assert store.get_task("a").state is TaskState.CANCELLED


def test_counts_cover_every_state(store):
    store.add_task(spec("a"))
    counts = store.counts()
    assert set(counts) == {
        "pending",
        "running",
        "awaiting_approval",
        "unknown",
        "succeeded",
        "failed",
        "cancelled",
        "blocked",
        "total",
    }
    assert counts["pending"] == 1
    assert counts["total"] == 1
