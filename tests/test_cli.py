"""The CLI: init, add, submit, run, stop, status, events, cancel, requeue, verify, wait."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from crashflow import __version__
from crashflow.cli import main
from crashflow.db import Database
from crashflow.external import ExternalService
from crashflow.store import TaskStore
from tests.helpers import REPO_ROOT, spec, wait_for


def run_cli(*argv: str, db: Path | None = None, expect: int | None = 0) -> tuple[int, str, str]:
    args = list(argv)
    if db is not None:
        args = ["--db", str(db), *args]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    proc = subprocess.run(
        [sys.executable, "-m", "crashflow", *args],
        env=env,
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=180,
    )
    if expect is not None:
        assert proc.returncode == expect, f"stdout={proc.stdout!r} stderr={proc.stderr!r}"
    return proc.returncode, proc.stdout, proc.stderr


def test_version_is_printed():
    proc = subprocess.run(
        [sys.executable, "-m", "crashflow", "--version"],
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT)},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0
    assert f"crashflow {__version__}" in proc.stdout


def test_init_creates_the_database(tmp_path):
    db = tmp_path / "cf.db"
    _, out, _ = run_cli("init", db=db)
    assert "initialised" in out
    assert db.exists()
    database = Database(db)
    try:
        assert database.query_one("PRAGMA journal_mode")["journal_mode"].lower() == "wal"
        assert database.query_one("SELECT COUNT(*) AS n FROM tasks")["n"] == 0
    finally:
        database.close()


def test_add_and_status(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    _, out, _ = run_cli("add", "--id", "a", "--type", "noop", db=db)
    assert json.loads(out) == {"id": "a", "created": True}
    _, out, _ = run_cli("add", "--id", "a", "--type", "noop", db=db)
    assert json.loads(out)["created"] is False  # identical resubmission is a no-op

    _, out, _ = run_cli("status", "--json", db=db)
    report = json.loads(out)
    assert report["counts"]["total"] == 1
    assert report["counts"]["pending"] == 1

    _, out, _ = run_cli("status", "--task", "a", db=db)
    assert json.loads(out)["id"] == "a"


def test_add_with_dependencies_and_priority(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", "--priority", "5", db=db)
    run_cli(
        "add",
        "--id",
        "b",
        "--type",
        "noop",
        "--deps",
        "a",
        "--payload",
        '{"n": 3}',
        db=db,
    )
    database = Database(db)
    try:
        store = TaskStore(database)
        assert store.get_task("a").priority == 5
        assert store.get_task("b").deps == ("a",)
        assert store.get_task("b").payload == {"n": 3}
    finally:
        database.close()


def test_add_rejects_an_unknown_dependency(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    code, _, err = run_cli("add", "--id", "a", "--type", "noop", "--deps", "ghost", db=db, expect=2)
    assert "ghost" in err


@pytest.mark.parametrize("payload", ["5", "[1, 2]", '"text"'])
def test_add_rejects_a_non_object_payload_with_a_clean_error(tmp_path, payload):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    _, _, err = run_cli(
        "add", "--id", "a", "--type", "noop", "--payload", payload, db=db, expect=2
    )
    assert err.startswith("error:")
    assert "Traceback" not in err


@pytest.mark.parametrize(
    "line,needle",
    [
        ('{"type": "noop"}', "missing required field 'id'"),
        ("[]", "JSON object"),
        ('{"id": "a", "type": "noop", "deps": "bc"}', "deps"),
    ],
)
def test_submit_reports_a_bad_line_with_its_line_number(tmp_path, line, needle):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    jsonl = tmp_path / "bad.jsonl"
    jsonl.write_text(line + "\n", encoding="utf-8")
    _, _, err = run_cli("submit", "--file", str(jsonl), db=db, expect=2)
    assert "line 1" in err
    assert needle in err


def test_submit_from_a_jsonl_file(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    jsonl = tmp_path / "tasks.jsonl"
    jsonl.write_text(
        "\n".join([spec("a").to_json(), spec("b", deps=["a"]).to_json(), "# comment", ""]),
        encoding="utf-8",
    )
    _, out, _ = run_cli("submit", "--file", str(jsonl), db=db)
    assert json.loads(out) == {"submitted": 2, "inserted": 2}
    _, out, _ = run_cli("submit", "--file", str(jsonl), db=db)
    assert json.loads(out) == {"submitted": 2, "inserted": 0}


def test_run_once_drains_the_graph(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "compute", "--payload", '{"n": 200}', db=db)
    run_cli("add", "--id", "b", "--type", "noop", "--deps", "a", db=db)
    _, out, _ = run_cli("run", "--once", "--worker-id", "w1", "--no-external", db=db)
    stats = json.loads(out)
    assert stats["worker_id"] == "w1"
    assert stats["claimed"] == 2
    assert stats["completed"] == 2

    _, out, _ = run_cli("status", "--json", db=db)
    assert json.loads(out)["counts"]["succeeded"] == 2


def test_run_once_with_an_external_effect(tmp_path):
    db = tmp_path / "cf.db"
    external = tmp_path / "ext.db"
    run_cli("init", db=db)
    run_cli(
        "add",
        "--id",
        "pay",
        "--type",
        "external",
        "--payload",
        '{"operation": "credit", "params": {"account": "a", "amount": 7}}',
        db=db,
    )
    _, out, _ = run_cli("run", "--once", "--worker-id", "w1", "--external", str(external), db=db)
    assert json.loads(out)["completed"] == 1
    service = ExternalService(external)
    try:
        audit = service.audit()
        assert audit["effects"] == 1
        assert audit["ledger"]["a"] == 7
        assert audit["duplicate_effects"] == 0
    finally:
        service.close()


def test_run_writes_a_stats_file(tmp_path):
    db = tmp_path / "cf.db"
    stats_file = tmp_path / "stats.json"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    run_cli(
        "run",
        "--once",
        "--worker-id",
        "w1",
        "--no-external",
        "--stats-file",
        str(stats_file),
        db=db,
    )
    assert json.loads(stats_file.read_text(encoding="utf-8"))["completed"] == 1


def test_run_with_a_type_filter_ignores_other_types(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    run_cli("add", "--id", "b", "--type", "compute", "--payload", '{"n": 10}', db=db)
    _, out, _ = run_cli(
        "run", "--once", "--worker-id", "w1", "--types", "compute", "--no-external", db=db
    )
    assert json.loads(out)["claimed"] == 1
    _, out, _ = run_cli("status", "--json", db=db)
    counts = json.loads(out)["counts"]
    assert counts["succeeded"] == 1
    assert counts["pending"] == 1


def test_stop_asks_a_running_worker_to_exit(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT)
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "crashflow",
            "run",
            "--db",
            str(db),
            "--worker-id",
            "w1",
            "--no-external",
            "--poll-ms",
            "20",
        ],
        env=env,
        cwd=str(REPO_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    try:
        wait_for(
            lambda: _count(db, "succeeded") == 1, timeout=30, what="the task to be executed"
        )
        run_cli("stop", "--worker-id", "w1", db=db)
        assert proc.wait(60) == 0
        assert json.loads(proc.stdout.read())["worker_id"] == "w1"
    finally:
        if proc.poll() is None:  # pragma: no cover - defensive
            proc.kill()
            proc.wait(30)


def test_stop_clear_removes_the_request(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("stop", "--worker-id", "w1", db=db)
    database = Database(db)
    try:
        store = TaskStore(database)
        assert store.shutdown_requested("w1") is True
        run_cli("stop", "--worker-id", "w1", "--clear", db=db)
        assert store.shutdown_requested("w1") is False
    finally:
        database.close()


def test_events_are_reported(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    run_cli("run", "--once", "--worker-id", "w1", "--no-external", db=db)
    _, out, _ = run_cli("events", "--task", "a", db=db)
    names = [e["event"] for e in json.loads(out)]
    assert names[0] == "created"
    assert "claimed" in names
    assert names[-1] == "succeeded"


def test_cancel_and_requeue(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    run_cli("add", "--id", "b", "--type", "noop", "--deps", "a", db=db)
    _, out, _ = run_cli("cancel", "a", "--cascade", db=db)
    assert json.loads(out)["outcome"] == "cancelled"

    _, out, _ = run_cli("status", "--json", db=db)
    counts = json.loads(out)["counts"]
    assert counts["cancelled"] == 2

    _, out, _ = run_cli("requeue", "a", db=db)
    assert json.loads(out)["reset"] == 2
    _, out, _ = run_cli("status", "--json", db=db)
    assert json.loads(out)["counts"]["pending"] == 2


def test_cancel_unknown_task_exits_non_zero(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    code, _, err = run_cli("cancel", "ghost", db=db, expect=2)
    assert "ghost" in err


def test_verify_reports_a_clean_store(tmp_path):
    db = tmp_path / "cf.db"
    external = tmp_path / "ext.db"
    run_cli("init", db=db)
    run_cli(
        "add",
        "--id",
        "a",
        "--type",
        "external",
        "--payload",
        '{"operation": "credit", "params": {"account": "x", "amount": 1}}',
        db=db,
    )
    run_cli("run", "--once", "--worker-id", "w1", "--external", str(external), db=db)
    _, out, _ = run_cli("verify", "--external", str(external), db=db)
    report = json.loads(out)
    assert report["ok"] is True
    assert report["task_store_problems"] == []
    assert report["external_audit"]["duplicate_effects"] == 0


def test_verify_exits_non_zero_on_a_broken_invariant(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    database = Database(db)
    try:
        database.execute("UPDATE tasks SET pending_deps = 5 WHERE id = 'a'")
    finally:
        database.close()
    code, out, _ = run_cli("verify", db=db, expect=1)
    kinds = {p["kind"] for p in json.loads(out)["task_store_problems"]}
    assert "pending_deps_drift" in kinds


def test_verify_does_not_create_a_missing_task_store(tmp_path):
    db = tmp_path / "typo.db"
    _, out, _ = run_cli("verify", db=db, expect=1)
    report = json.loads(out)
    assert report["ok"] is False
    assert {p["kind"] for p in report["task_store_problems"]} == {"task_db_missing"}
    assert not db.exists()


def test_verify_does_not_create_a_missing_external_store(tmp_path):
    db = tmp_path / "cf.db"
    external = tmp_path / "typo-external.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    _, out, _ = run_cli("verify", "--external", str(external), db=db, expect=1)
    report = json.loads(out)
    assert report["ok"] is False
    assert report["task_store_problems"] == [
        {"kind": "external_db_missing", "path": str(external)}
    ]
    assert not external.exists()


def test_wait_returns_when_the_graph_is_idle(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    _, out, _ = run_cli("wait", "--timeout-ms", "1000", db=db, expect=1)
    assert json.loads(out)["idle"] is False
    run_cli("run", "--once", "--worker-id", "w1", "--no-external", db=db)
    _, out, _ = run_cli("wait", "--timeout-ms", "1000", db=db)
    assert json.loads(out)["idle"] is True


def test_simulator_audit(tmp_path):
    external = tmp_path / "ext.db"
    service = ExternalService(external)
    try:
        service.apply(
            idempotency_key="k", fencing_token=1, operation="credit",
            params={"account": "a", "amount": 3},
        )
    finally:
        service.close()
    _, out, _ = run_cli("simulator", "--external-db", str(external), "audit")
    audit = json.loads(out)
    assert audit["effects"] == 1
    assert audit["ledger"] == {"a": 3}


def test_common_options_work_before_and_after_the_subcommand(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("--db", str(db), "init")
    _, out, _ = run_cli("add", "--db", str(db), "--id", "a", "--type", "noop")
    assert json.loads(out)["created"] is True


def test_main_returns_a_code_without_exiting(tmp_path, capsys):
    db = tmp_path / "cf.db"
    assert main(["--db", str(db), "init"]) == 0
    assert main(["--db", str(db), "add", "--id", "a", "--type", "noop"]) == 0
    assert main(["--db", str(db), "status", "--json"]) == 0
    assert "pending" in capsys.readouterr().out


def _count(db: Path, state: str) -> int:
    database = Database(db)
    try:
        return TaskStore(database).counts().get(state, 0)
    finally:
        database.close()


@pytest.mark.parametrize("durability", ["full", "normal", "off"])
def test_durability_choices_are_accepted(tmp_path, durability):
    db = tmp_path / f"{durability}.db"
    run_cli("--durability", durability, "init", db=db)
    assert db.exists()


def test_status_reports_an_empty_checkpoint_as_present(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    database = Database(db)
    try:
        store = TaskStore(database)
        claim = store.claim("w1")[0]
        assert store.save_checkpoint("a", claim.fencing_token, {})
    finally:
        database.close()
    _, out, _ = run_cli("status", "--task", "a", db=db)
    detail = json.loads(out)
    assert detail["has_checkpoint"] is True


def test_requeue_running_requires_force(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    run_cli("add", "--id", "a", "--type", "noop", db=db)
    database = Database(db)
    try:
        TaskStore(database).claim("w1")
    finally:
        database.close()
    _, _, err = run_cli("requeue", "a", db=db, expect=2)
    assert "force" in err
    _, out, _ = run_cli("requeue", "a", "--force", db=db)
    assert json.loads(out)["reset"] == 1
    _, out, _ = run_cli("status", "--task", "a", db=db)
    assert json.loads(out)["state"] == "pending"


def test_duration_ms_bounds_a_run(tmp_path):
    db = tmp_path / "cf.db"
    run_cli("init", db=db)
    started = time.monotonic()
    _, out, _ = run_cli(
        "run", "--worker-id", "w1", "--duration-ms", "300", "--no-external", db=db
    )
    assert time.monotonic() - started < 60
    assert json.loads(out)["claimed"] == 0

def test_status_review_is_read_only_and_omits_payload(tmp_path):
    db = tmp_path / "cf.db"
    database = Database(db)
    database.initialize()
    store = TaskStore(database)
    try:
        store.add_task(spec("draft-42", payload={"raw_request": "private-payload"}))
        token = store.claim("worker")[0].fencing_token
        assert store.begin_uncertain_effect("draft-42", token, "save_draft", details={
            "target": "local draft store", "content_key": "draft-42", "secret": "private-detail"
        })
        assert store.fail("draft-42", token, "connection lost")
        _, out, _ = run_cli("status", "--task", "draft-42", "--review", db=db)
        report = json.loads(out)
        assert report["state"] == "unknown"
        assert report["attempted_effects"][0]["target"] == "local draft store"
        assert report["attempted_effects"][0]["content_key"] == "draft-42"
        assert report["attempted_effects"][0]["started_at_utc"].endswith("+00:00")
        assert "private-" not in out
        assert "Do not retry" in report["guidance"]["multiple_or_inconclusive"]
        assert store.get_task("draft-42").state == "unknown"
        assert store.claim("another-worker") == []
        _, original, _ = run_cli("status", "--task", "draft-42", db=db)
        assert json.loads(original)["uncertain_effects"][0]["details"]["secret"] == "private-detail"
        store.resolve_unknown("draft-42", outcome="succeeded")
        _, out, _ = run_cli("status", "--task", "draft-42", "--review", db=db)
        assert json.loads(out)["guidance"] is None
    finally:
        database.close()
