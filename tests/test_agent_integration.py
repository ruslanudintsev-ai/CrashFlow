"""End-to-end integration scenarios with a simulated browser agent.

These tests combine the CrashFlow CLI/worker, the process-isolated handler
runtime, a non-idempotent "site" (plain INSERT, no dedupe) and real hard
process termination. They are the executable specification of the contract
described in ``docs/INTEGRATION.md``.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from crashflow.db import Database
from crashflow.store import TaskStore
from tests.agent_handlers import site_count, site_posts, site_verify
from tests.helpers import REPO_ROOT, pid_alive, spawn_worker, wait_for

BROWSER = "tests.agent_handlers:browser_publish"
APPROVAL = "tests.agent_handlers:approval_publish"


def _env() -> dict[str, str]:
    env = os.environ.copy()
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(REPO_ROOT) + (os.pathsep + existing if existing else "")
    return env


def cli(*argv: str, timeout: float = 90.0) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "crashflow", *argv],
        cwd=str(REPO_ROOT),
        env=_env(),
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def cli_ok(*argv: str, timeout: float = 90.0) -> subprocess.CompletedProcess:
    proc = cli(*argv, timeout=timeout)
    assert proc.returncode == 0, f"crashflow {' '.join(argv)} failed:\n{proc.stdout}\n{proc.stderr}"
    return proc


def cli_json(*argv: str, timeout: float = 90.0):
    proc = cli_ok(*argv, timeout=timeout)
    return json.loads(proc.stdout)


def run_stats(db: Path, *extra: str, timeout: float = 90.0) -> dict:
    proc = cli_ok(
        "run",
        "--db",
        str(db),
        "--once",
        "--no-external",
        "--log-level",
        "ERROR",
        *extra,
        timeout=timeout,
    )
    return json.loads(proc.stdout.strip().splitlines()[-1])


def add_task(db: Path, task_id: str, task_type: str, payload: dict, *extra: str) -> None:
    cli_ok(
        "add",
        "--db",
        str(db),
        "--id",
        task_id,
        "--type",
        task_type,
        "--payload",
        json.dumps(payload),
        *extra,
    )


def open_store(db: Path) -> TaskStore:
    database = Database(db, busy_timeout_ms=10_000)
    database.initialize()
    return TaskStore(database)


@pytest.fixture
def db(db_path) -> Path:
    cli_ok("init", "--db", str(db_path))
    return db_path


def _read_pid(path: Path) -> int:
    wait_for(
        lambda: path.exists() and path.read_text(encoding="utf-8").strip() != "",
        timeout=30,
        what="pid file",
    )
    return int(path.read_text(encoding="utf-8").strip())


# ---------------------------------------------------------------- scenarios


def test_crash_after_publish_is_not_republished(db, tmp_path):
    """The WebHands scenario: publish happened, the agent died right after.

    CrashFlow must park the task for verification, never publish again, and
    finish with exactly one post once a human resolves the unknown outcome.
    """
    site_db = str(tmp_path / "site.db")
    text = "fake post: crash right after publish"
    add_task(
        db,
        "publish-1",
        "browser",
        {"site_db": site_db, "text": text, "mode": "crash_after_publish"},
        "--max-attempts",
        "5",
    )

    stats = run_stats(
        db,
        "--threads",
        "1",
        "--lease-ms",
        "2000",
        "--heartbeat-ms",
        "100",
        "--shutdown-grace-ms",
        "100",
        "--retry-base-ms",
        "10",
        "--retry-max-ms",
        "20",
        "--isolated-handler",
        f"browser={BROWSER}",
    )
    assert stats["claimed"] == 1
    assert stats["completed"] == 0
    assert stats["failed"] == 1

    status = cli_json("status", "--db", str(db), "--task", "publish-1")
    assert status["state"] == "unknown"
    assert status["owner"] is None
    assert status["fencing_token"] is None
    assert [e["effect"] for e in status["uncertain_effects"]] == ["publish"]
    assert status["uncertain_effects"][0]["details"] == {"text": text}
    assert status["has_checkpoint"] is True
    assert site_posts(site_db) == [text]

    events = cli_json("events", "--db", str(db), "--task", "publish-1")
    kinds = [e["event"] for e in events]
    assert kinds.count("claimed") == 1
    assert "retry_scheduled" not in kinds
    assert "outcome_unknown" in kinds

    # A second worker run, even much later, must not repeat the publication.
    again = run_stats(
        db,
        "--threads",
        "1",
        "--lease-ms",
        "2000",
        "--heartbeat-ms",
        "100",
        "--shutdown-grace-ms",
        "100",
        "--isolated-handler",
        f"browser={BROWSER}",
    )
    assert again["claimed"] == 0
    assert again["completed"] == 0
    assert site_posts(site_db) == [text]
    assert cli_json("status", "--db", str(db), "--task", "publish-1")["state"] == "unknown"

    # A human verifies the page independently and resolves the unknown outcome.
    assert site_verify(site_db, text)
    resolved = cli_json(
        "resolve",
        "--db",
        str(db),
        "publish-1",
        "--outcome",
        "succeeded",
        "--result",
        json.dumps({"verified": True}),
        "--reason",
        "post is visible on the fake page",
    )
    assert resolved == {"id": "publish-1", "state": "succeeded"}
    status = cli_json("status", "--db", str(db), "--task", "publish-1")
    assert status["state"] == "succeeded"
    assert status["result"] == {"verified": True}
    assert status["has_checkpoint"] is False
    assert status["uncertain_effects"] == []
    assert status["approvals"] == []
    assert site_posts(site_db) == [text]
    verify = cli_json("verify", "--db", str(db))
    assert verify["ok"] is True
    assert verify["task_store_problems"] == []


def test_crash_before_publish_retries_and_publishes_once(db, tmp_path):
    site_db = str(tmp_path / "site.db")
    text = "fake post: crash before publish"
    add_task(
        db,
        "publish-2",
        "browser",
        {"site_db": site_db, "text": text, "mode": "crash_before_publish"},
        "--max-attempts",
        "3",
    )
    stats = run_stats(
        db,
        "--threads",
        "1",
        "--lease-ms",
        "2000",
        "--heartbeat-ms",
        "100",
        "--shutdown-grace-ms",
        "100",
        "--retry-base-ms",
        "10",
        "--retry-max-ms",
        "20",
        "--isolated-handler",
        f"browser={BROWSER}",
    )
    assert stats["claimed"] == 2
    assert stats["failed"] == 1
    assert stats["completed"] == 1
    assert site_posts(site_db) == [text]
    status = cli_json("status", "--db", str(db), "--task", "publish-2")
    assert status["state"] == "succeeded"
    assert status["result"] == {"published": True, "text": text}
    assert status["attempt"] == 1
    assert status["has_checkpoint"] is False
    kinds = [e["event"] for e in cli_json("events", "--db", str(db), "--task", "publish-2")]
    assert "outcome_unknown" not in kinds
    assert "retry_scheduled" in kinds
    assert kinds.count("claimed") == 2
    assert cli_json("verify", "--db", str(db))["ok"] is True


def test_worker_process_hard_killed_mid_publish_parks_unknown(db, tmp_path):
    """Kill the whole worker process after the isolated agent published.

    Neither the surviving child nor the next worker may repeat the action.
    """
    site_db = str(tmp_path / "site.db")
    text = "fake post: worker killed mid-publish"
    ready_file = tmp_path / "ready"
    pid_file = tmp_path / "child.pid"
    go_file = tmp_path / "go"
    add_task(
        db,
        "publish-3",
        "browser",
        {
            "site_db": site_db,
            "text": text,
            "mode": "hang_after_publish",
            "ready_file": str(ready_file),
            "pid_file": str(pid_file),
            "go_file": str(go_file),
        },
        "--max-attempts",
        "5",
    )
    process = spawn_worker(
        db,
        worker_id="w-killed",
        extra=[
            "--no-external",
            "--isolated-handler",
            f"browser={BROWSER}",
            "--threads",
            "1",
            "--lease-ms",
            "500",
            "--heartbeat-ms",
            "100",
            "--reap-ms",
            "100",
            "--poll-ms",
            "10",
            "--shutdown-grace-ms",
            "100",
        ],
    )
    try:
        wait_for(lambda: ready_file.exists(), timeout=30, what="agent to publish and pause")
        child_pid = _read_pid(pid_file)
        assert site_posts(site_db) == [text]
        assert pid_alive(child_pid)

        process.kill()  # TerminateProcess / SIGKILL: no cleanup runs
        process.wait(timeout=15)
    finally:
        if process.poll() is None:  # pragma: no cover - safety net
            process.kill()
            process.wait(timeout=15)
    # The orphaned child notices its channel is gone and exits.
    wait_for(lambda: not pid_alive(child_pid), timeout=20, what="orphaned child to exit")

    # A brand-new worker recovers: the lease expired, the marker is open, so
    # the task is parked as unknown without ever being claimed again.
    stats = run_stats(
        db,
        "--threads",
        "1",
        "--lease-ms",
        "500",
        "--heartbeat-ms",
        "100",
        "--reap-ms",
        "50",
        "--poll-ms",
        "10",
        "--shutdown-grace-ms",
        "100",
        "--isolated-handler",
        f"browser={BROWSER}",
    )
    assert stats["claimed"] == 0
    assert stats["completed"] == 0
    status = cli_json("status", "--db", str(db), "--task", "publish-3")
    assert status["state"] == "unknown"
    assert [e["effect"] for e in status["uncertain_effects"]] == ["publish"]
    assert site_posts(site_db) == [text]
    events = cli_json("events", "--db", str(db), "--task", "publish-3")
    assert [e["event"] for e in events].count("claimed") == 1
    unknown = [e for e in events if e["event"] == "outcome_unknown"]
    assert len(unknown) == 1
    assert unknown[0]["detail"]["reason"] == "lease_expired"
    assert cli_json("verify", "--db", str(db))["ok"] is True

    assert site_verify(site_db, text)
    cli_ok(
        "resolve",
        "--db",
        str(db),
        "publish-3",
        "--outcome",
        "succeeded",
        "--result",
        '{"verified": true}',
        "--reason",
        "verified after manual check",
    )
    assert site_posts(site_db) == [text]


def test_inprocess_worker_hard_killed_mid_publish_parks_unknown(db, tmp_path):
    """Same guarantee for a handler that runs inside the worker process."""
    site_db = str(tmp_path / "site.db")
    text = "fake post: in-process worker killed mid-publish"
    ready_file = tmp_path / "ready"
    pid_file = tmp_path / "worker.pid"
    go_file = tmp_path / "go"
    add_task(
        db,
        "publish-4",
        "browser",
        {
            "site_db": site_db,
            "text": text,
            "mode": "hang_after_publish",
            "ready_file": str(ready_file),
            "pid_file": str(pid_file),
            "go_file": str(go_file),
        },
        "--max-attempts",
        "5",
    )
    process = subprocess.Popen(
        [
            sys.executable,
            str(REPO_ROOT / "tests" / "inprocess_runner.py"),
            "--db",
            str(db),
            "--handler-name",
            "browser",
            "--handler-target",
            BROWSER,
            "--lease-ms",
            "400",
            "--heartbeat-ms",
            "80",
            "--shutdown-grace-ms",
            "100",
        ],
        cwd=str(REPO_ROOT),
        env=_env(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_for(lambda: ready_file.exists(), timeout=30, what="in-process agent to publish")
        worker_pid = _read_pid(pid_file)
        assert worker_pid == process.pid
        assert site_posts(site_db) == [text]
        process.kill()
        process.wait(timeout=15)
    finally:
        if process.poll() is None:  # pragma: no cover - safety net
            process.kill()
            process.wait(timeout=15)
    assert not pid_alive(worker_pid)

    store = open_store(db)
    try:
        # Wait for the lease to expire, then let a reaper recover it.
        wait_for(
            lambda: store.reclaim_expired() > 0,
            timeout=15,
            interval=0.05,
            what="lease expiry recovery",
        )
        row = store.get_task("publish-4")
        assert row.state == "unknown"
        assert [e["effect"] for e in store.uncertain_effects("publish-4")] == ["publish"]
        # The intermediate state survived the hard kill.
        assert store.load_checkpoint("publish-4") == {
            "publish_started": True,
            "text": text,
        }
        assert store.claim("probe") == []
        assert store.verify() == []
        events = store.events(task_id="publish-4")
        assert [e["event"] for e in events].count("claimed") == 1
        assert "outcome_unknown" in [e["event"] for e in events]
        assert site_posts(site_db) == [text]
        # Only an explicit operator decision can move it forward.
        assert store.resolve_unknown(
            "publish-4", outcome="succeeded", result={"verified": True}
        ) == "succeeded"
        assert site_posts(site_db) == [text]
    finally:
        store.db.close()


def test_cli_approval_round_trip_and_denial(db, tmp_path):
    site_db = str(tmp_path / "site.db")
    text = "fake post needing approval"
    add_task(db, "approve-me", "approval", {"site_db": site_db, "text": text})

    stats = run_stats(
        db,
        "--threads",
        "1",
        "--shutdown-grace-ms",
        "100",
        "--isolated-handler",
        f"approval={APPROVAL}",
    )
    assert stats["claimed"] == 1
    assert stats["paused"] == 1
    status = cli_json("status", "--db", str(db), "--task", "approve-me")
    assert status["state"] == "awaiting_approval"
    assert status["owner"] is None
    assert status["fencing_token"] is None
    assert [(a["action"], a["decision"]) for a in status["approvals"]] == [
        ("publish", "pending")
    ]
    assert status["approvals"][0]["details"] == {"text": text}
    assert status["approvals"][0]["requested_by"]
    assert status["has_checkpoint"] is True
    assert site_count(site_db, text) == 0

    # No worker runs the task while approval is pending.
    idle = run_stats(
        db,
        "--threads",
        "1",
        "--shutdown-grace-ms",
        "100",
        "--isolated-handler",
        f"approval={APPROVAL}",
    )
    assert idle["claimed"] == 0
    assert site_count(site_db, text) == 0

    granted = cli_json(
        "approve", "--db", str(db), "approve-me", "publish", "--reason", "ok in fake test"
    )
    assert granted == {"id": "approve-me", "action": "publish", "approved": True}
    assert cli_json("status", "--db", str(db), "--task", "approve-me")["state"] == "pending"
    # Approving a request that is no longer pending exits with status 1.
    repeat = cli(
        "approve", "--db", str(db), "approve-me", "publish", "--reason", "again"
    )
    assert repeat.returncode == 1

    stats = run_stats(
        db,
        "--threads",
        "1",
        "--shutdown-grace-ms",
        "100",
        "--isolated-handler",
        f"approval={APPROVAL}",
    )
    assert stats["completed"] == 1
    status = cli_json("status", "--db", str(db), "--task", "approve-me")
    assert status["state"] == "succeeded"
    assert status["result"] == {"published": True, "draft": text}
    assert status["approvals"] == []
    assert status["has_checkpoint"] is False
    assert site_posts(site_db) == [text]
    kinds = [e["event"] for e in cli_json("events", "--db", str(db), "--task", "approve-me")]
    assert "approval_requested" in kinds
    assert "approval_granted" in kinds

    # Denial path: the task is cancelled and nothing is published.
    denied_text = "fake post that must never be published"
    add_task(db, "deny-me", "approval", {"site_db": site_db, "text": denied_text})
    run_stats(
        db,
        "--threads",
        "1",
        "--shutdown-grace-ms",
        "100",
        "--isolated-handler",
        f"approval={APPROVAL}",
    )
    denied = cli_json(
        "deny", "--db", str(db), "deny-me", "publish", "--reason", "not allowed in fake test"
    )
    assert denied == {"id": "deny-me", "action": "publish", "denied": True}
    status = cli_json("status", "--db", str(db), "--task", "deny-me")
    assert status["state"] == "cancelled"
    assert "not allowed in fake test" in status["error"]
    assert status["approvals"] == []
    assert site_count(site_db, denied_text) == 0
    assert cli_json("verify", "--db", str(db))["ok"] is True


def test_cli_resolve_retry_after_unknown_outcome(db, tmp_path):
    site_db = str(tmp_path / "site.db")
    text = "fake post: uncertain then retried"
    add_task(
        db,
        "uncertain-1",
        "browser",
        {"site_db": site_db, "text": text, "mode": "uncertain"},
        "--max-attempts",
        "3",
    )
    stats = run_stats(
        db,
        "--threads",
        "1",
        "--shutdown-grace-ms",
        "100",
        "--isolated-handler",
        f"browser={BROWSER}",
    )
    assert stats["unknown"] == 1
    status = cli_json("status", "--db", str(db), "--task", "uncertain-1")
    assert status["state"] == "unknown"
    assert site_count(site_db, text) == 0

    # Operator confirms nothing was published and explicitly allows a retry.
    cli_ok(
        "resolve",
        "--db",
        str(db),
        "uncertain-1",
        "--outcome",
        "retry",
        "--reason",
        "verified absent on page",
    )
    stats = run_stats(
        db,
        "--threads",
        "1",
        "--shutdown-grace-ms",
        "100",
        "--retry-base-ms",
        "10",
        "--retry-max-ms",
        "20",
        "--isolated-handler",
        f"browser={BROWSER}",
    )
    assert stats["completed"] == 1
    status = cli_json("status", "--db", str(db), "--task", "uncertain-1")
    assert status["state"] == "succeeded"
    assert status["result"] == {"published": True, "text": text}
    assert site_posts(site_db) == [text]
    assert cli_json("verify", "--db", str(db))["ok"] is True


def test_cli_checkpoint_resumes_after_child_crash(db, tmp_path):
    log_file = tmp_path / "steps.log"
    add_task(
        db,
        "walk-1",
        "walk",
        {
            "steps": ["open", "fill", "verify", "publish"],
            "log_file": str(log_file),
            "crash_on_step": 2,
            "pid_file": str(tmp_path / "child.pid"),
        },
        "--max-attempts",
        "3",
    )
    stats = run_stats(
        db,
        "--threads",
        "1",
        "--shutdown-grace-ms",
        "100",
        "--retry-base-ms",
        "10",
        "--retry-max-ms",
        "20",
        "--isolated-handler",
        "walk=tests.agent_handlers:checkpoint_steps",
    )
    assert stats["claimed"] == 2
    assert stats["failed"] == 1
    assert stats["completed"] == 1
    status = cli_json("status", "--db", str(db), "--task", "walk-1")
    assert status["state"] == "succeeded"
    assert status["result"] == {"done": 4, "steps_done": 4}
    assert status["has_checkpoint"] is False
    assert log_file.read_text(encoding="utf-8").splitlines() == [
        "open",
        "fill",
        "verify",
        "publish",
    ]
    assert cli_json("verify", "--db", str(db))["ok"] is True


def test_cli_rejects_malformed_isolated_handler_spec(db):
    proc = cli("run", "--db", str(db), "--once", "--isolated-handler", "missing-equals")
    assert proc.returncode == 2
    assert "TYPE=module:function" in proc.stderr
