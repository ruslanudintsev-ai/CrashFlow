"""State must survive closing the database, and a full restart of every process."""

from __future__ import annotations

import sqlite3

import pytest

from crashflow.clock import ManualClock
from crashflow.db import Database
from crashflow.external import ExternalService
from crashflow.handlers import default_registry
from crashflow.retry import RetryPolicy
from crashflow.store import TaskStore
from tests.helpers import drain, spec


def reopen(path, *, clock: ManualClock | None = None) -> tuple[Database, TaskStore]:
    db = Database(path, busy_timeout_ms=5_000)
    db.initialize()
    store = TaskStore(
        db,
        clock=clock,
        default_lease_ms=10_000,
        retry_policy=RetryPolicy(base_ms=100, max_ms=1_000, jitter=0.0),
    )
    return db, store


def test_journal_mode_is_wal(db):
    assert db.query_one("PRAGMA journal_mode")["journal_mode"].lower() == "wal"


def test_schema_version_is_recorded(db):
    row = db.query_one("SELECT value FROM meta WHERE key = 'schema_version'")
    assert row["value"] == "2"


def test_v1_database_is_migrated_in_place(db_path):
    # A v1 database had no checkpoints/approvals/uncertain_effects tables.
    db = Database(db_path)
    db.initialize()
    for table in ("checkpoints", "approvals", "uncertain_effects"):
        db.execute(f"DROP TABLE {table}")
    db.execute("UPDATE meta SET value = '1' WHERE key = 'schema_version'")
    db.close()

    reopened = Database(db_path)
    reopened.initialize()
    try:
        row = reopened.query_one("SELECT value FROM meta WHERE key = 'schema_version'")
        assert row["value"] == "2"
        names = {
            r["name"]
            for r in reopened.query("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        assert {"checkpoints", "approvals", "uncertain_effects"} <= names
    finally:
        reopened.close()


def test_initialize_is_idempotent(db_path):
    first = Database(db_path)
    first.initialize()
    first.close()
    second = Database(db_path)
    second.initialize()  # must not raise or duplicate seed rows
    assert second.query_one("SELECT COUNT(*) AS n FROM counters")["n"] >= 1
    second.close()


def test_tasks_and_dependencies_survive_reopen(db_path):
    db = Database(db_path)
    db.initialize()
    store = TaskStore(db, clock=ManualClock())
    store.add_tasks([spec("a"), spec("b", deps=["a"]), spec("c", deps=["b"], priority=7)])
    db.close()

    db2, store2 = reopen(db_path, clock=ManualClock())
    try:
        assert store2.counts()["total"] == 3
        assert store2.get_task("b").deps == ("a",)
        assert store2.get_task("c").priority == 7
        assert store2.get_task("c").pending_deps == 1
    finally:
        db2.close()


def test_completed_graph_stays_completed_after_restart(db_path):
    db = Database(db_path)
    db.initialize()
    clock = ManualClock()
    store = TaskStore(db, clock=clock, default_lease_ms=10_000)
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    drain(store, default_registry(), clock=clock)
    assert store.get_task("b").state == "succeeded"
    db.close()

    db2, store2 = reopen(db_path, clock=ManualClock())
    try:
        assert store2.counts() == {
            "pending": 0,
            "running": 0,
            "awaiting_approval": 0,
            "unknown": 0,
            "succeeded": 2,
            "failed": 0,
            "cancelled": 0,
            "blocked": 0,
            "total": 2,
        }
        assert store2.is_idle()
        assert store2.verify() == []
    finally:
        db2.close()


def test_a_running_lease_is_recovered_after_restart(db_path):
    db = Database(db_path)
    db.initialize()
    clock = ManualClock()
    store = TaskStore(db, clock=clock, default_lease_ms=10_000)
    store.add_task(spec("a"))
    claimed = store.claim("w1", limit=1, lease_ms=10_000)
    assert [c.id for c in claimed] == ["a"]
    db.close()  # the "process" is gone while the task is still running

    clock2 = ManualClock(start_ms=clock.now_ms())
    db2, store2 = reopen(db_path, clock=clock2)
    try:
        row = store2.get_task("a")
        assert row.state == "running"
        assert row.owner == "w1"
        # Nothing reclaims it until the lease actually expires.
        assert store2.reclaim_expired() == 0
        clock2.advance(10_001)
        assert store2.reclaim_expired() == 1
        assert store2.get_task("a").state == "pending"
        assert store2.get_task("a").reclaims == 1
    finally:
        db2.close()


def test_retry_backoff_state_survives_restart(db_path):
    db = Database(db_path)
    db.initialize()
    clock = ManualClock()
    store = TaskStore(
        db,
        clock=clock,
        retry_policy=RetryPolicy(base_ms=500, max_ms=5_000, jitter=0.0),
    )
    store.add_task(spec("a", "always_fail", max_attempts=3))
    claimed = store.claim("w1", limit=1, lease_ms=10_000)
    store.fail(claimed[0].id, claimed[0].fencing_token, "boom", worker_id="w1")
    before = store.get_task("a")
    db.close()

    db2, store2 = reopen(db_path, clock=ManualClock(start_ms=clock.now_ms()))
    try:
        after = store2.get_task("a")
        assert after.attempt == before.attempt == 1
        assert after.next_run_at == before.next_run_at
        assert after.error == "boom"
    finally:
        db2.close()


def test_event_log_survives_restart_and_is_ordered(db_path):
    db = Database(db_path)
    db.initialize()
    clock = ManualClock()
    store = TaskStore(db, clock=clock)
    store.add_task(spec("a"))
    claimed = store.claim("w1", limit=1, lease_ms=10_000)
    store.complete(claimed[0].id, claimed[0].fencing_token, {"ok": True}, worker_id="w1")
    db.close()

    db2, store2 = reopen(db_path)
    try:
        events = store2.events(task_id="a", limit=100)
        names = [e["event"] for e in events]
        assert names[0] == "created"
        assert "claimed" in names
        assert names[-1] == "succeeded"
        assert [e["seq"] for e in events] == sorted(e["seq"] for e in events)
        # A restart must not reset the sequence: new events continue after the old ones.
        store2.add_task(spec("b"))
        assert store2.events(since_seq=events[-1]["seq"], limit=100)[0]["task_id"] == "b"
    finally:
        db2.close()


def test_external_ledger_survives_restart(ext_path):
    service = ExternalService(ext_path)
    service.apply(
        idempotency_key="k1",
        fencing_token=1,
        operation="credit",
        params={"account": "a", "amount": 5},
    )
    service.close()

    service2 = ExternalService(ext_path)
    try:
        audit = service2.audit()
        assert audit["operations"] == 1
        assert audit["effects"] == 1
        assert audit["ledger"]["a"] == 5
        # A replay after a restart is still deduplicated.
        replay = service2.apply(
            idempotency_key="k1",
            fencing_token=1,
            operation="credit",
            params={"account": "a", "amount": 5},
        )
        assert replay["duplicate"] is True
        assert service2.effect_count("k1") == 1
    finally:
        service2.close()


def test_fencing_counter_never_goes_backwards_across_restart(db_path):
    db = Database(db_path)
    db.initialize()
    store = TaskStore(db, clock=ManualClock())
    store.add_tasks([spec("a"), spec("b")])
    first = store.claim("w1", limit=2, lease_ms=10_000)
    highest = max(c.fencing_token for c in first)
    db.close()

    db2, store2 = reopen(db_path, clock=ManualClock())
    try:
        store2.add_task(spec("c"))
        after = store2.claim("w2", limit=1, lease_ms=10_000)
        assert after[0].fencing_token > highest
    finally:
        db2.close()


def test_stop_request_survives_restart(db_path):
    db = Database(db_path)
    db.initialize()
    store = TaskStore(db, clock=ManualClock())
    store.request_shutdown("w1")
    db.close()

    db2, store2 = reopen(db_path)
    try:
        assert store2.shutdown_requested("w1") is True
        store2.clear_shutdown("w1")
        assert store2.shutdown_requested("w1") is False
    finally:
        db2.close()


def test_reopening_a_newer_schema_version_is_refused(db_path):
    db = Database(db_path)
    db.initialize()
    db.execute("UPDATE meta SET value = '99' WHERE key = 'schema_version'")
    db.close()

    db2 = Database(db_path)
    with pytest.raises(RuntimeError):
        db2.initialize()
    db2.close()


def test_a_corrupt_database_file_is_reported_not_silently_reset(db_path):
    db_path.write_bytes(b"this is not a sqlite database" * 200)
    db = Database(db_path)
    with pytest.raises(sqlite3.DatabaseError):
        db.initialize()
    db.close()
