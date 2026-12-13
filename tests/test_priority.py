"""Priority ordering and starvation freedom through aging."""

from __future__ import annotations

from crashflow.clock import ManualClock
from crashflow.db import Database
from crashflow.store import TaskStore
from tests.helpers import spec


def test_higher_priority_is_claimed_first(store):
    store.add_tasks([spec("low", priority=1), spec("high", priority=10), spec("mid", priority=5)])
    assert [c.id for c in store.claim("w1", limit=3)] == ["high", "mid", "low"]


def test_equal_priority_is_fifo_then_by_id(store, clock):
    store.add_task(spec("b"))
    clock.advance(1)
    store.add_task(spec("a"))
    clock.advance(1)
    store.add_task(spec("c"))
    assert [c.id for c in store.claim("w1", limit=3)] == ["b", "a", "c"]


def test_aging_lets_an_old_low_priority_task_win(db_path):
    clock = ManualClock()
    database = Database(db_path)
    database.initialize()
    store = TaskStore(database, clock=clock, aging_ms=1_000, default_lease_ms=10_000)
    try:
        store.add_task(spec("old", priority=0))
        clock.advance(10_000)
        store.add_task(spec("new", priority=5))
        # old: 0 + 10 = 10 effective, new: 5 + 0 = 5
        assert [c.id for c in store.claim("w1", limit=2)] == ["old", "new"]
    finally:
        database.close()


def test_aging_is_measured_in_whole_intervals(db_path):
    clock = ManualClock()
    database = Database(db_path)
    database.initialize()
    store = TaskStore(database, clock=clock, aging_ms=1_000, default_lease_ms=10_000)
    try:
        store.add_task(spec("old", priority=0))
        clock.advance(999)
        store.add_task(spec("new", priority=1))
        # 999 ms is not yet a full aging interval, so priority wins.
        assert [c.id for c in store.claim("w1", limit=2)] == ["new", "old"]
    finally:
        database.close()


def test_low_priority_task_is_not_starved_by_a_constant_high_priority_stream(db_path):
    """A continuous stream of high-priority arrivals must not starve one low task.

    Aging makes a task's effective priority ``priority + age / aging_ms``. A task
    created at time ``s`` ranks below a low-priority task created at time 0 once
    ``s`` exceeds the priority gap times the aging interval, so the set of tasks
    that can outrank the low-priority one is finite even though arrivals never
    stop.
    """
    clock = ManualClock()
    database = Database(db_path)
    database.initialize()
    store = TaskStore(database, clock=clock, aging_ms=100, default_lease_ms=10_000)
    try:
        gap = 10
        store.add_task(spec("starving", priority=0))
        claimed_order: list[str] = []
        for round_index in range(40):
            clock.advance(100)
            store.add_task(spec(f"hot{round_index}", priority=gap))
            claims = store.claim("w1", limit=1)
            if claims:
                claimed_order.append(claims[0].id)

        assert "starving" in claimed_order, "the low priority task was starved"
        position = claimed_order.index("starving")
        # It wins as soon as its age overtakes the priority gap.
        assert 0 < position <= gap + 2
        leftovers = [c.id for c in store.claim("w1", limit=100)]
        assert "starving" not in leftovers
        assert len(leftovers) + len(claimed_order) == 41
    finally:
        database.close()


def test_priority_does_not_override_dependencies(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"], priority=100)])
    assert [c.id for c in store.claim("w1", limit=5)] == ["a"]


def test_aging_does_not_reorder_tasks_of_the_same_priority(store, clock):
    store.add_task(spec("first", priority=3))
    clock.advance(50_000)
    store.add_task(spec("second", priority=3))
    assert [c.id for c in store.claim("w1", limit=2)] == ["first", "second"]


def test_negative_priorities_are_supported(store):
    store.add_tasks([spec("neg", priority=-5), spec("zero", priority=0)])
    assert [c.id for c in store.claim("w1", limit=2)] == ["zero", "neg"]
