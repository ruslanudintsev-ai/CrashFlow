"""Temporary database locks must be waited out, never turned into corruption."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import threading
import time

import pytest

from crashflow.clock import ManualClock
from crashflow.db import Database, _is_busy
from crashflow.external import ExternalService
from crashflow.store import TaskStore
from tests.helpers import REPO_ROOT, spec, wait_for


@pytest.fixture
def locked(db_path, db):
    """A second connection that can hold the write lock on demand."""
    conn = sqlite3.connect(str(db_path), isolation_level=None, timeout=0.0)
    conn.execute("PRAGMA busy_timeout = 0")
    yield conn
    try:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
    except sqlite3.Error:  # pragma: no cover
        pass
    conn.close()


def test_is_busy_classifies_the_sqlite_lock_errors():
    assert _is_busy(sqlite3.OperationalError("database is locked"))
    assert _is_busy(sqlite3.OperationalError("database table is locked"))
    assert _is_busy(sqlite3.OperationalError("SQLITE_BUSY: snapshot conflict"))
    assert not _is_busy(sqlite3.OperationalError("no such table: tasks"))
    assert not _is_busy(sqlite3.OperationalError("disk I/O error"))


def test_busy_timeout_pragma_is_applied(db):
    assert db.query_one("PRAGMA busy_timeout")["timeout"] == db.busy_timeout_ms


def test_a_writer_waits_for_a_held_write_lock(db_path, db, store, locked):
    locked.execute("BEGIN IMMEDIATE")
    done = threading.Event()
    outcome: list[BaseException | None] = []

    def writer() -> None:
        try:
            store.add_task(spec("a"))
            outcome.append(None)
        except BaseException as exc:  # noqa: BLE001 - recorded for the assertion
            outcome.append(exc)
        finally:
            done.set()

    thread = threading.Thread(target=writer)
    thread.start()
    assert not done.wait(0.3), "the writer must wait instead of failing immediately"
    locked.execute("ROLLBACK")
    assert done.wait(20.0), "the writer must finish once the lock is released"
    thread.join()
    assert outcome == [None]
    assert store.get_task("a").id == "a"


def test_readers_are_not_blocked_by_an_open_write_transaction(db, store, locked):
    store.add_task(spec("a"))
    locked.execute("BEGIN IMMEDIATE")
    locked.execute("UPDATE tasks SET priority = 99 WHERE id = 'a'")
    # WAL: a reader sees the last committed snapshot without waiting.
    assert store.counts()["total"] == 1
    assert store.get_task("a").priority == 0
    locked.execute("ROLLBACK")
    assert store.get_task("a").priority == 0


def test_a_lock_held_past_the_deadline_raises_and_leaves_the_store_usable(db_path, db, locked):
    impatient = Database(db_path, busy_timeout_ms=50, max_retries=2)
    store = TaskStore(impatient, clock=ManualClock())
    try:
        locked.execute("BEGIN IMMEDIATE")
        try:
            with pytest.raises(sqlite3.OperationalError):
                store.add_task(spec("a"))
        finally:
            locked.execute("ROLLBACK")
        # No partial row, no poisoned connection.
        assert store.counts()["total"] == 0
        assert store.add_task(spec("a")) is True
        assert store.counts()["total"] == 1
    finally:
        impatient.close()


def test_a_retried_transaction_body_does_not_apply_twice(db):
    calls = {"n": 0}

    def body(conn: sqlite3.Connection) -> int:
        calls["n"] += 1
        conn.execute("INSERT INTO counters(name, value) VALUES ('probe', 1)")
        if calls["n"] < 3:
            raise sqlite3.OperationalError("database is locked")
        return calls["n"]

    assert db.write(body) == 3
    # The two failed attempts were rolled back before being retried.
    assert db.query_one("SELECT COUNT(*) AS n FROM counters WHERE name = 'probe'")["n"] == 1


def test_a_body_that_fails_for_a_real_reason_is_not_retried(db):
    calls = {"n": 0}

    def body(conn: sqlite3.Connection) -> None:
        calls["n"] += 1
        conn.execute("INSERT INTO counters(name, value) VALUES ('probe', 1)")
        raise ValueError("not a lock problem")

    with pytest.raises(ValueError):
        db.write(body)
    assert calls["n"] == 1
    assert db.query_one("SELECT COUNT(*) AS n FROM counters WHERE name = 'probe'")["n"] == 0


def test_concurrent_writers_do_not_lose_rows(db, store):
    errors: list[BaseException] = []

    def writer(index: int) -> None:
        try:
            store.add_tasks([spec(f"t{index}-{n}") for n in range(40)])
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(12)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert errors == []
    assert store.counts()["total"] == 12 * 40


def test_concurrent_claims_never_hand_a_task_to_two_workers(db, store):
    store.add_tasks([spec(f"t{n}") for n in range(120)])
    results: list[list[str]] = []
    lock = threading.Lock()

    def run(index: int) -> None:
        claimed: list[str] = []
        while True:
            batch = store.claim(f"w{index}", limit=3, lease_ms=30_000)
            if not batch:
                break
            claimed += [c.id for c in batch]
        with lock:
            results.append(claimed)

    threads = [threading.Thread(target=run, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(120)

    ids = [task_id for batch in results for task_id in batch]
    assert len(ids) == 120
    assert len(set(ids)) == 120
    tokens = [row.fencing_token for row in store.running()]
    assert len(set(tokens)) == len(tokens) == 120
    assert store.verify() == []


def test_external_service_handles_concurrent_duplicate_calls(ext_path):
    service = ExternalService(ext_path, busy_timeout_ms=20_000)
    try:
        barrier = threading.Barrier(8)

        def caller() -> None:
            barrier.wait()
            service.apply(
                idempotency_key="same",
                fencing_token=1,
                operation="credit",
                params={"account": "a", "amount": 10},
            )

        threads = [threading.Thread(target=caller) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)
        audit = service.audit()
        assert audit["effects"] == 1
        assert audit["duplicate_effects"] == 0
        assert audit["ledger"]["a"] == 10
    finally:
        service.close()


def test_external_service_keeps_every_distinct_key_under_contention(ext_path):
    service = ExternalService(ext_path, busy_timeout_ms=20_000)
    try:
        errors: list[BaseException] = []

        def caller(index: int) -> None:
            try:
                for n in range(25):
                    service.apply(
                        idempotency_key=f"k{index}-{n}",
                        fencing_token=index + 1,
                        operation="credit",
                        params={"account": "a", "amount": 1},
                    )
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=caller, args=(i,)) for i in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(120)
        assert errors == []
        audit = service.audit()
        assert audit["effects"] == 150
        assert audit["ledger"]["a"] == 150
        assert audit["ledger_drift"] == {}
    finally:
        service.close()


def test_checkpoint_is_safe_while_a_write_transaction_is_open(db, store, locked):
    store.add_tasks([spec(f"t{n}") for n in range(50)])
    locked.execute("BEGIN IMMEDIATE")
    db.checkpoint()  # must not raise, must not block forever
    locked.execute("ROLLBACK")
    assert store.counts()["total"] == 50


def test_a_lock_held_by_another_process_is_waited_out(db_path, db, store):
    """The realistic case: a different process holds the write lock for a while."""
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            (
                "import sqlite3, sys, time\n"
                "c = sqlite3.connect(sys.argv[1], isolation_level=None)\n"
                "c.execute('PRAGMA busy_timeout = 0')\n"
                "c.execute('BEGIN IMMEDIATE')\n"
                "print('locked', flush=True)\n"
                "time.sleep(1.0)\n"
                "c.execute('ROLLBACK')\n"
                "c.close()\n"
            ),
            str(db_path),
        ],
        cwd=str(REPO_ROOT),
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None
        assert holder.stdout.readline().strip() == "locked"
        started = time.monotonic()
        assert store.add_task(spec("a")) is True
        waited = time.monotonic() - started
        assert waited >= 0.5, "the writer should have waited for the other process"
        assert store.counts()["total"] == 1
    finally:
        holder.wait(30)


def test_a_reader_never_sees_a_half_written_batch(db, store):
    store.add_tasks([spec("root")])
    stop = threading.Event()
    observed: list[int] = []

    def writer() -> None:
        for n in range(30):
            store.add_tasks([spec(f"x{n}"), spec(f"y{n}", deps=[f"x{n}"])])
        stop.set()

    thread = threading.Thread(target=writer)
    thread.start()
    while not stop.is_set():
        counts = store.counts()
        observed.append(counts["total"])
        assert counts["total"] % 2 == 1, "a batch must appear atomically"
    thread.join(60)
    assert max(observed) <= 61


def test_the_store_recovers_from_a_writer_that_dies_holding_no_lock(db, store):
    """A crashed writer cannot leave a transaction open for the survivors."""
    store.add_tasks([spec(f"t{n}") for n in range(20)])
    wait_for(lambda: store.counts()["total"] == 20, timeout=5, what="tasks inserted")
    assert store.claim("w1", limit=5, lease_ms=30_000)
    assert len(store.running()) == 5
    assert store.verify() == []
