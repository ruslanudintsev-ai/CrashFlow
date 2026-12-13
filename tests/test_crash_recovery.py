"""Forced termination of real worker processes.

Every test here spawns actual ``python -m crashflow run`` subprocesses and kills
them hard (``TerminateProcess`` on Windows, ``SIGKILL`` elsewhere), or lets the
external simulator kill them with ``os._exit(137)`` in the window between
"effect applied" and "result stored". Nothing is mocked.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

import pytest

from crashflow.db import Database
from crashflow.external import ExternalService
from crashflow.store import TaskStore
from tests.helpers import REPO_ROOT, spawn_worker, terminate, wait_for

pytestmark = pytest.mark.crash


def cli(*argv: str) -> str:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    proc = subprocess.run(
        [sys.executable, "-m", "crashflow", *argv],
        env=env,
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert proc.returncode == 0, f"argv={argv} stdout={proc.stdout!r} stderr={proc.stderr!r}"
    return proc.stdout


def open_store(db: Path) -> tuple[Database, TaskStore]:
    database = Database(db, busy_timeout_ms=10_000)
    database.initialize()
    return database, TaskStore(database, default_lease_ms=2_000)


def add_tasks(db: Path, specs: list[dict]) -> None:
    payload = "\n".join(json.dumps(s) for s in specs)
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT)
    proc = subprocess.run(
        [sys.executable, "-m", "crashflow", "--db", str(db), "submit", "--file", "-"],
        env=env,
        cwd=str(REPO_ROOT),
        input=payload,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert proc.returncode == 0, proc.stderr


def counts(db: Path) -> dict[str, int]:
    database, store = open_store(db)
    try:
        return store.counts()
    finally:
        database.close()


def task_spec(task_id: str, task_type: str = "noop", **kwargs) -> dict:
    out = {"id": task_id, "type": task_type, "payload": kwargs.pop("payload", {})}
    out.update(kwargs)
    return out


def test_a_killed_worker_does_not_lose_its_tasks(tmp_path):
    db = tmp_path / "cf.db"
    add_tasks(db, [task_spec(f"t{n}", "sleep", payload={"ms": 2500}) for n in range(12)])
    worker = spawn_worker(db, worker_id="doomed", extra=["--threads", "2", "--lease-ms", "1000"])
    try:
        wait_for(
            lambda: counts(db)["running"] >= 2, timeout=30, what="the worker to claim tasks"
        )
        worker.kill()
        worker.wait(30)
        assert worker.returncode != 0
    finally:
        terminate(worker)

    # The leases are still held by a dead process; they must expire and be reclaimed.
    assert counts(db)["running"] >= 1
    cli("--db", str(db), "run", "--once", "--worker-id", "rescuer", "--no-external")
    final = counts(db)
    assert final["succeeded"] == 12
    assert final["total"] == 12

    database, store = open_store(db)
    try:
        assert store.verify() == []
        reclaimed = [e for e in store.events(limit=1000) if e["event"] == "lease_expired_reclaimed"]
        assert reclaimed, "the expired lease should be recorded in the event log"
    finally:
        database.close()


def test_crash_after_apply_does_not_duplicate_the_effect(tmp_path):
    db = tmp_path / "cf.db"
    external = tmp_path / "ext.db"
    service = ExternalService(external)
    try:
        service.set_fault("credit", "crash_after_apply", remaining=1)
    finally:
        service.close()

    add_tasks(
        db,
        [
            task_spec(
                "pay",
                "external",
                payload={"operation": "credit", "params": {"account": "a", "amount": 25}},
            )
        ],
    )
    doomed = spawn_worker(
        db,
        worker_id="doomed",
        external=str(external),
        extra=["--once", "--lease-ms", "1000"],
    )
    assert doomed.wait(120) == 137, "the simulator should have killed the worker"
    assert counts(db)["succeeded"] == 0

    # The effect is committed, but the worker died before it could record anything.
    service = ExternalService(external)
    try:
        assert service.audit()["effects"] == 1
    finally:
        service.close()

    time.sleep(1.2)  # let the dead worker's lease expire
    cli("--db", str(db), "run", "--once", "--worker-id", "rescuer", "--external", str(external))
    assert counts(db)["succeeded"] == 1

    service = ExternalService(external)
    try:
        audit = service.audit()
        assert audit["effects"] == 1
        assert audit["duplicate_effects"] == 0
        assert audit["ledger"] == {"a": 25}
        assert audit["ledger_drift"] == {}
        assert audit["missing_effects"] == 0
        assert audit["duplicate_calls"] >= 1, "the retry should have been deduplicated"
    finally:
        service.close()


def test_crash_before_apply_leaves_no_effect_and_the_retry_applies_once(tmp_path):
    db = tmp_path / "cf.db"
    external = tmp_path / "ext.db"
    service = ExternalService(external)
    try:
        service.set_fault("credit", "crash_before_apply", remaining=1)
    finally:
        service.close()

    add_tasks(
        db,
        [
            task_spec(
                "pay",
                "external",
                payload={"operation": "credit", "params": {"account": "a", "amount": -4}},
            )
        ],
    )
    doomed = spawn_worker(
        db, worker_id="doomed", external=str(external), extra=["--once", "--lease-ms", "1000"]
    )
    assert doomed.wait(120) == 137

    service = ExternalService(external)
    try:
        assert service.audit()["effects"] == 0
    finally:
        service.close()

    time.sleep(1.2)
    cli("--db", str(db), "run", "--once", "--worker-id", "rescuer", "--external", str(external))
    assert counts(db)["succeeded"] == 1

    service = ExternalService(external)
    try:
        audit = service.audit()
        assert audit["effects"] == 1
        assert audit["duplicate_effects"] == 0
        assert audit["ledger"] == {"a": -4}
    finally:
        service.close()


def test_lost_response_after_apply_is_retried_with_the_same_key(tmp_path):
    db = tmp_path / "cf.db"
    external = tmp_path / "ext.db"
    service = ExternalService(external)
    try:
        service.set_fault("credit", "error_after_apply", remaining=1)
    finally:
        service.close()

    add_tasks(
        db,
        [
            task_spec(
                "pay",
                "external",
                payload={"operation": "credit", "params": {"account": "z", "amount": 9}},
                max_attempts=3,
            )
        ],
    )
    cli(
        "--db",
        str(db),
        "run",
        "--once",
        "--worker-id",
        "w1",
        "--external",
        str(external),
        "--retry-base-ms",
        "50",
        "--retry-max-ms",
        "200",
    )
    assert counts(db)["succeeded"] == 1

    service = ExternalService(external)
    try:
        audit = service.audit()
        assert audit["effects"] == 1
        assert audit["duplicate_effects"] == 0
        assert audit["ledger"] == {"z": 9}
    finally:
        service.close()


def test_repeated_kills_never_lose_or_duplicate(tmp_path):
    db = tmp_path / "cf.db"
    external = tmp_path / "ext.db"
    rng = random.Random(20261213)
    paid = 120
    slow = 40
    total = paid + slow
    add_tasks(
        db,
        [
            task_spec(
                f"pay{n}",
                "external",
                payload={"operation": "credit", "params": {"account": f"a{n % 5}", "amount": 1}},
                max_attempts=5,
                max_reclaims=50,
            )
            for n in range(paid)
        ]
        + [
            task_spec(f"slow{n}", "sleep", payload={"ms": 400}, max_reclaims=50)
            for n in range(slow)
        ],
    )

    workers: list[subprocess.Popen] = []
    deadline = time.monotonic() + 240
    try:
        for round_index in range(4):
            for slot in range(3):
                workers.append(
                    spawn_worker(
                        db,
                        worker_id=f"r{round_index}-w{slot}",
                        external=str(external),
                        extra=["--threads", "2", "--lease-ms", "800", "--batch", "2"],
                    )
                )
            time.sleep(rng.uniform(0.6, 1.4))
            for victim in rng.sample(workers, k=min(2, len(workers))):
                if victim.poll() is None:
                    victim.kill()
                    victim.wait(30)

        # A survivor set keeps running until the graph drains.
        for slot in range(2):
            workers.append(
                spawn_worker(
                    db,
                    worker_id=f"final-{slot}",
                    external=str(external),
                    extra=["--lease-ms", "800", "--batch", "4", "--poll-ms", "20"],
                )
            )
        while time.monotonic() < deadline:
            state = counts(db)
            if state["succeeded"] + state["failed"] + state["cancelled"] == total:
                break
            time.sleep(0.5)
        else:  # pragma: no cover - only on a genuine hang
            pytest.fail(f"graph did not drain: {counts(db)}")
    finally:
        for worker in workers:
            terminate(worker)

    final = counts(db)
    assert final["total"] == total
    assert final["succeeded"] == total, f"lost or stuck tasks: {final}"

    database, store = open_store(db)
    try:
        assert store.verify() == []
    finally:
        database.close()

    service = ExternalService(external)
    try:
        audit = service.audit()
        assert audit["effects"] == paid
        assert audit["duplicate_effects"] == 0
        assert audit["missing_effects"] == 0
        assert audit["ledger_drift"] == {}
        assert sum(audit["ledger"].values()) == paid
    finally:
        service.close()


def test_a_killed_worker_does_not_consume_the_retry_budget(tmp_path):
    db = tmp_path / "cf.db"
    add_tasks(db, [task_spec("slow", "sleep", payload={"ms": 3000}, max_attempts=1)])
    worker = spawn_worker(db, worker_id="doomed", extra=["--lease-ms", "1000"])
    try:
        wait_for(lambda: counts(db)["running"] == 1, timeout=30, what="the task to start")
        worker.kill()
        worker.wait(30)
    finally:
        terminate(worker)

    time.sleep(1.2)
    cli("--db", str(db), "run", "--once", "--worker-id", "rescuer", "--no-external")
    database, store = open_store(db)
    try:
        row = store.get_task("slow")
        assert row.state == "succeeded"
        assert row.attempt == 0, "a crash must not consume the task's own retry budget"
        assert row.reclaims == 1
    finally:
        database.close()


def test_state_survives_a_full_restart_of_every_process(tmp_path):
    db = tmp_path / "cf.db"
    add_tasks(
        db,
        [
            task_spec("a", "compute", payload={"n": 100}),
            task_spec("b", "compute", payload={"n": 100}, deps=["a"]),
            task_spec("c", "compute", payload={"n": 100}, deps=["b"]),
        ],
    )
    first = spawn_worker(db, worker_id="w1", extra=["--once", "--lease-ms", "1000"])
    assert first.wait(180) == 0
    before = counts(db)
    assert before["succeeded"] == 3

    # "Restart": nothing is running, a brand new process inspects the database.
    after = json.loads(cli("--db", str(db), "status", "--json"))
    assert after["counts"] == before
    assert after["running"] == []
    assert json.loads(cli("--db", str(db), "verify"))["ok"] is True
    assert counts(db)["succeeded"] == 3


def test_a_hung_handler_is_stopped_by_the_heartbeat_timeout(tmp_path):
    db = tmp_path / "cf.db"
    add_tasks(
        db,
        [task_spec("hang", "hang", max_attempts=1, timeout_ms=1000)],
    )
    started = time.monotonic()
    cli(
        "--db",
        str(db),
        "run",
        "--once",
        "--worker-id",
        "w1",
        "--no-external",
        "--lease-ms",
        "5000",
        "--heartbeat-ms",
        "100",
    )
    elapsed = time.monotonic() - started
    assert elapsed < 60, "a hung handler must not hang the worker"
    database, store = open_store(db)
    try:
        row = store.get_task("hang")
        assert row.state == "failed"
        assert "timeout" in (row.error or "").lower()
    finally:
        database.close()
