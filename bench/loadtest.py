"""CrashFlow chaos load test.

Runs a real graph of dependent tasks on real worker processes while injecting
every failure the specification calls for:

* worker processes killed at random (``TerminateProcess`` / ``SIGKILL``);
* leases that expire while a task is still executing;
* duplicate submissions and duplicate external calls;
* temporary exclusive locks on the task database;
* external failures *before* the operation is applied and *after* it is
  applied (including losing the response and killing the caller in that window).

Nothing is mocked: workers are separate OS processes, the external simulator is
a separate database file, and the faults are injected by the simulator itself.

Usage::

    python -m bench.loadtest                       # 10 000 tasks, 16 processes
    python -m bench.loadtest --tasks 500 --procs 4 # quick smoke run

Exit code 0 means every invariant held.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sqlite3
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from crashflow.db import Database  # noqa: E402
from crashflow.external import ExternalService  # noqa: E402
from crashflow.models import TaskSpec  # noqa: E402
from crashflow.store import TaskStore  # noqa: E402

# --------------------------------------------------------------------- workload


def build_specs(total: int, *, seed: int, external_every: int, hang_tasks: int) -> list[TaskSpec]:
    """A mixed DAG: chains, fan-out/fan-in and isolated tasks.

    Roughly one task in ``external_every`` performs an external credit, so the
    simulator sees thousands of idempotent operations. Dependencies only ever
    point at earlier ids, which keeps the graph acyclic by construction.
    """
    rng = random.Random(seed)
    specs: list[TaskSpec] = []
    for index in range(total):
        task_id = f"t{index:06d}"
        deps: tuple[str, ...] = ()
        if index > 0:
            roll = rng.random()
            if roll < 0.55:
                deps = (f"t{rng.randrange(index):06d}",)
            elif roll < 0.75:
                first = rng.randrange(index)
                second = rng.randrange(index)
                deps = tuple(sorted({f"t{first:06d}", f"t{second:06d}"}))
        priority = rng.choice([-5, -1, 0, 0, 0, 1, 3, 9])
        if index % external_every == 0:
            specs.append(
                TaskSpec(
                    id=task_id,
                    type="external",
                    payload={
                        "operation": "credit",
                        "params": {"account": f"acct{index % 37:02d}", "amount": 1 + index % 7},
                    },
                    deps=deps,
                    priority=priority,
                    max_attempts=8,
                    max_reclaims=200,
                    timeout_ms=30_000,
                )
            )
        elif index % 97 == 0:
            specs.append(
                TaskSpec(
                    id=task_id,
                    type="sleep",
                    payload={"ms": rng.choice([150, 400, 900])},
                    deps=deps,
                    priority=priority,
                    max_reclaims=200,
                    timeout_ms=30_000,
                )
            )
        elif index % 53 == 0:
            specs.append(
                TaskSpec(
                    id=task_id,
                    type="flaky",
                    payload={"fail_times": 2},
                    deps=deps,
                    priority=priority,
                    max_attempts=8,
                    max_reclaims=200,
                    timeout_ms=30_000,
                )
            )
        else:
            specs.append(
                TaskSpec(
                    id=task_id,
                    type="compute",
                    payload={"iterations": rng.choice([200, 800, 2000])},
                    deps=deps,
                    priority=priority,
                    max_reclaims=200,
                    timeout_ms=30_000,
                )
            )
    for n in range(hang_tasks):
        specs.append(
            TaskSpec(
                id=f"hang{n:03d}",
                type="hang",
                deps=(),
                priority=10,
                max_attempts=1,
                max_reclaims=5,
                timeout_ms=2_000,
            )
        )
    return specs


def expected_external_effects(specs: list[TaskSpec]) -> dict[str, int]:
    totals: dict[str, int] = {}
    for spec in specs:
        if spec.type == "external":
            account = str(spec.payload["params"]["account"])
            totals[account] = totals.get(account, 0) + int(spec.payload["params"]["amount"])
    return totals


# ------------------------------------------------------------------- chaos loop


@dataclass
class Options:
    tasks: int = 10_000
    procs: int = 16
    threads: int = 2
    batch: int = 8
    lease_ms: int = 2_000
    heartbeat_ms: int = 400
    reap_ms: int = 300
    poll_ms: int = 10
    kill_interval_s: float = 1.0
    kills_per_round: int = 2
    lock_interval_s: float = 2.5
    lock_hold_ms: int = 120
    seed: int = 20261213
    external_every: int = 5
    hang_tasks: int = 4
    fault_probability: float = 0.03
    timeout_s: float = 1_800.0
    workdir: Path = field(default_factory=lambda: REPO_ROOT / "bench" / "out")


class LoadTest:
    def __init__(self, options: Options) -> None:
        self.options = options
        self.rng = random.Random(options.seed)
        self.db_path = options.workdir / "crashflow.db"
        self.external_path = options.workdir / "external.db"
        self.workers: dict[str, subprocess.Popen] = {}
        self.kills = 0
        self.kill_attempts = 0
        self.spawns = 0
        self.locks = 0
        self.lock_attempts = 0
        self.started = time.monotonic()
        self.log_path = options.workdir / "workers.log"

    # ------------------------------------------------------------------ setup

    def prepare(self) -> list[TaskSpec]:
        self.options.workdir.mkdir(parents=True, exist_ok=True)
        for path in (self.db_path, self.external_path):
            for suffix in ("", "-wal", "-shm"):
                candidate = Path(str(path) + suffix)
                if candidate.exists():
                    candidate.unlink()

        specs = build_specs(
            self.options.tasks,
            seed=self.options.seed,
            external_every=self.options.external_every,
            hang_tasks=self.options.hang_tasks,
        )
        db = Database(self.db_path, busy_timeout_ms=60_000)
        db.initialize()
        store = TaskStore(db, aging_ms=1_000, default_lease_ms=self.options.lease_ms)
        inserted = store.add_tasks(specs)
        # Duplicate submission: the identical batch must be a no-op.
        duplicates = store.add_tasks(specs)
        self.log(
            f"submitted {inserted} tasks ({len(specs)} specs),"
            f" duplicates inserted: {duplicates}"
        )
        assert duplicates == 0, "re-submitting an identical batch must insert nothing"
        db.close()

        service = ExternalService(self.external_path, busy_timeout_ms=60_000)
        try:
            p = self.options.fault_probability
            service.set_fault("credit", "unavailable_before_apply", probability=p)
            service.set_fault("credit", "error_after_apply", probability=p)
            service.set_fault("credit", "crash_before_apply", probability=p / 4)
            service.set_fault("credit", "crash_after_apply", probability=p / 4)
        finally:
            service.close()
        return specs

    # ----------------------------------------------------------------- workers

    def spawn(self, worker_id: str) -> None:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(REPO_ROOT) + (
            os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
        )
        cmd = [
            sys.executable,
            "-m",
            "crashflow",
            "run",
            "--db",
            str(self.db_path),
            "--external",
            str(self.external_path),
            "--worker-id",
            worker_id,
            "--threads",
            str(self.options.threads),
            "--batch",
            str(self.options.batch),
            "--lease-ms",
            str(self.options.lease_ms),
            "--heartbeat-ms",
            str(self.options.heartbeat_ms),
            "--reap-ms",
            str(self.options.reap_ms),
            "--poll-ms",
            str(self.options.poll_ms),
            "--log-level",
            "ERROR",
        ]
        with open(self.log_path, "ab") as log:
            log.write(f"\n=== {worker_id} ===\n".encode())
            self.workers[worker_id] = subprocess.Popen(
                cmd, env=env, cwd=str(REPO_ROOT), stdout=log, stderr=log
            )
        self.spawns += 1

    def kill(self, worker_id: str) -> None:
        self.kill_attempts += 1
        process = self.workers.get(worker_id)
        if process is None or process.poll() is not None:
            return
        process.kill()
        process.wait(30)
        self.kills += 1

    def maintain(self) -> None:
        """Replace dead workers; workers that died from a simulator crash too."""
        for worker_id, process in list(self.workers.items()):
            if process.poll() is not None:
                self.workers.pop(worker_id)
        while len(self.workers) < self.options.procs:
            self.spawn(f"w{self.spawns:03d}")

    def hold_lock(self) -> None:
        """Take the write lock away from the workers for a moment.

        The wait must not be zero: with ``busy_timeout = 0`` the injector loses
        the race against a saturated worker pool and silently injects nothing,
        which is a chaos run that passes without having tested locks at all.
        """
        self.lock_attempts += 1
        conn = sqlite3.connect(str(self.db_path), isolation_level=None, timeout=0.25)
        try:
            conn.execute("PRAGMA busy_timeout = 250")
            conn.execute("BEGIN IMMEDIATE")
            time.sleep(self.options.lock_hold_ms / 1000.0)
            conn.execute("ROLLBACK")
            self.locks += 1
        except sqlite3.Error:
            pass
        finally:
            conn.close()

    def stop_workers(self) -> None:
        for process in self.workers.values():
            if process.poll() is None:
                process.terminate()
        deadline = time.monotonic() + 30
        for process in self.workers.values():
            while process.poll() is None and time.monotonic() < deadline:
                time.sleep(0.1)
            if process.poll() is None:  # pragma: no cover - stubborn worker
                process.kill()
                process.wait(30)

    # ------------------------------------------------------------------ status

    def store(self) -> tuple[Database, TaskStore]:
        db = Database(self.db_path, busy_timeout_ms=60_000)
        db.initialize()
        return db, TaskStore(db)

    def counts(self) -> dict[str, int]:
        db, store = self.store()
        try:
            return store.counts()
        finally:
            db.close()

    def log(self, message: str) -> None:
        elapsed = time.monotonic() - self.started
        print(f"[{elapsed:7.1f}s] {message}", flush=True)

    # -------------------------------------------------------------------- run

    def run(self) -> dict:
        options = self.options
        specs = self.prepare()
        expected = expected_external_effects(specs)

        self.maintain()
        next_kill = time.monotonic() + options.kill_interval_s
        next_lock = time.monotonic() + options.lock_interval_s
        last_report = time.monotonic()
        deadline = self.started + options.timeout_s

        while True:
            now = time.monotonic()
            if now > deadline:
                break
            counts = self.counts()
            outstanding = counts["pending"] + counts["running"]
            if outstanding == 0:
                break
            if now >= next_kill:
                victims = self.rng.sample(
                    sorted(self.workers), k=min(options.kills_per_round, len(self.workers))
                )
                for worker_id in victims:
                    self.kill(worker_id)
                next_kill = now + options.kill_interval_s
            if now >= next_lock:
                self.hold_lock()
                next_lock = now + options.lock_interval_s
            self.maintain()
            if now - last_report >= 10:
                last_report = now
                self.log(
                    f"pending={counts['pending']} running={counts['running']} "
                    f"succeeded={counts['succeeded']} failed={counts['failed']} "
                    f"kills={self.kills} locks={self.locks}"
                )
            time.sleep(0.2)

        self.stop_workers()
        return self.audit(specs, expected)

    # ------------------------------------------------------------------ audit

    def audit(self, specs: list[TaskSpec], expected_ledger: dict[str, int]) -> dict:
        db, store = self.store()
        try:
            counts = store.counts()
            problems = store.verify()
            stuck = [row.id for row in store.list_tasks(state="running", limit=100)]
            stuck += [row.id for row in store.list_tasks(state="pending", limit=100)]
            unfinished = [row.id for row in store.list_tasks(state="blocked", limit=100)]
            event_counts: dict[str, int] = {}
            seq = 0
            while True:
                batch = store.events(since_seq=seq, limit=5_000)
                if not batch:
                    break
                seq = batch[-1]["seq"]
                for event in batch:
                    event_counts[event["event"]] = event_counts.get(event["event"], 0) + 1
            non_succeeded = [
                {"id": row.id, "state": row.state, "error": row.error}
                for row in store.list_tasks(limit=1_000_000)
                if row.state != "succeeded"
            ]
        finally:
            db.close()

        service = ExternalService(self.external_path, busy_timeout_ms=60_000)
        try:
            external = service.audit()
        finally:
            service.close()

        expected_effects = sum(1 for spec in specs if spec.type == "external")
        hangs = {spec.id for spec in specs if spec.type == "hang"}
        unexpected = [
            row
            for row in non_succeeded
            if not (row["id"] in hangs and row["state"] == "failed")
        ]

        checks = {
            "no_lost_tasks": counts["total"] == len(specs),
            "all_tasks_terminal": counts["pending"] == 0 and counts["running"] == 0,
            "no_unexpected_failures": not unexpected,
            "store_invariants_hold": not problems,
            "no_duplicate_effects": external["duplicate_effects"] == 0,
            "no_missing_effects": external["missing_effects"] == 0,
            "no_orphan_effects": external["orphan_effects"] == 0,
            "no_ledger_drift": external["ledger_drift"] == {},
            "every_expected_effect_applied": external["effects"] == expected_effects,
            "ledger_matches_the_plan": external["ledger"] == expected_ledger,
            "nothing_left_blocked": not unfinished,
            # A chaos run that could not inject its chaos proves nothing, so
            # the audit fails instead of passing vacuously.
            "worker_kills_happened": self.kill_attempts == 0 or self.kills > 0,
            "lock_injection_happened": self.lock_attempts == 0 or self.locks > 0,
        }
        return {
            "ok": all(checks.values()),
            "checks": checks,
            "counts": counts,
            "tasks": len(specs),
            "expected_external_effects": expected_effects,
            "external": external,
            "store_problems": problems[:20],
            "stuck_sample": stuck[:20],
            "blocked_sample": unfinished[:20],
            "unexpected_failures_sample": unexpected[:20],
            "events": event_counts,
            "chaos": {
                "kills": self.kills,
                "kill_attempts": self.kill_attempts,
                "worker_spawns": self.spawns,
                "db_locks": self.locks,
                "db_lock_attempts": self.lock_attempts,
                "elapsed_s": round(time.monotonic() - self.started, 1),
            },
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=int, default=10_000)
    parser.add_argument("--procs", type=int, default=16)
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--batch", type=int, default=8)
    parser.add_argument("--lease-ms", type=int, default=2_000)
    parser.add_argument("--heartbeat-ms", type=int, default=400)
    parser.add_argument("--reap-ms", type=int, default=300)
    parser.add_argument("--kill-interval-s", type=float, default=1.0)
    parser.add_argument("--kills-per-round", type=int, default=2)
    parser.add_argument("--lock-interval-s", type=float, default=2.5)
    parser.add_argument("--lock-hold-ms", type=int, default=120)
    parser.add_argument("--seed", type=int, default=20261213)
    parser.add_argument("--external-every", type=int, default=5)
    parser.add_argument("--hang-tasks", type=int, default=4)
    parser.add_argument("--fault-probability", type=float, default=0.03)
    parser.add_argument("--timeout-s", type=float, default=1_800.0)
    parser.add_argument("--workdir", type=Path, default=REPO_ROOT / "bench" / "out")
    parser.add_argument("--report", type=Path, default=None)
    args = parser.parse_args(argv)

    options = Options(
        tasks=args.tasks,
        procs=args.procs,
        threads=args.threads,
        batch=args.batch,
        lease_ms=args.lease_ms,
        heartbeat_ms=args.heartbeat_ms,
        reap_ms=args.reap_ms,
        kill_interval_s=args.kill_interval_s,
        kills_per_round=args.kills_per_round,
        lock_interval_s=args.lock_interval_s,
        lock_hold_ms=args.lock_hold_ms,
        seed=args.seed,
        external_every=args.external_every,
        hang_tasks=args.hang_tasks,
        fault_probability=args.fault_probability,
        timeout_s=args.timeout_s,
        workdir=args.workdir,
    )
    report = LoadTest(options).run()
    text = json.dumps(report, indent=2, sort_keys=True, default=str)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(text, encoding="utf-8")
    print(text)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
