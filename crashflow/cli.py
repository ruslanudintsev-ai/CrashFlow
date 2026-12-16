"""Command line interface: submit, run, stop, inspect and audit a CrashFlow database."""

from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import sqlite3
import sys
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from crashflow import __version__
from crashflow.db import Database
from crashflow.errors import CrashFlowError
from crashflow.external import ExternalService, open_client
from crashflow.handlers import default_registry
from crashflow.models import TaskSpec
from crashflow.retry import RetryPolicy
from crashflow.store import TaskStore
from crashflow.worker import Worker, WorkerConfig

DEFAULT_DB = "crashflow.db"


# --------------------------------------------------------------------- plumbing


def _add_common(parser: argparse.ArgumentParser) -> None:
    """Add the shared options.

    Every shared option uses ``SUPPRESS`` so that it may be given either before
    or after the subcommand: a subparser default would otherwise clobber a value
    parsed at the top level. Real defaults are applied in :func:`main`.
    """
    parser.add_argument("--db", default=argparse.SUPPRESS, help="path to the CrashFlow database")
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default=argparse.SUPPRESS,
        help="logging verbosity",
    )
    parser.add_argument(
        "--busy-timeout-ms",
        type=int,
        default=argparse.SUPPRESS,
        help="SQLite busy timeout",
    )
    parser.add_argument(
        "--durability",
        choices=("full", "normal", "off"),
        default=argparse.SUPPRESS,
        help="PRAGMA synchronous; 'full' survives OS crashes, 'normal' only process crashes",
    )
    parser.add_argument(
        "--aging-ms", type=int, default=argparse.SUPPRESS, help="priority aging interval"
    )
    parser.add_argument(
        "--no-events", action="store_true", default=argparse.SUPPRESS, help="disable the event log"
    )


_COMMON_DEFAULTS: dict[str, object] = {
    "db": DEFAULT_DB,
    "busy_timeout_ms": 30_000,
    "durability": "normal",
    "aging_ms": 1_000,
    "no_events": False,
    "log_level": "WARNING",
}


def _open_store(args: argparse.Namespace, *, create: bool = True) -> tuple[Database, TaskStore]:
    db = Database(
        args.db,
        busy_timeout_ms=args.busy_timeout_ms,
        durability=args.durability,
    )
    if create or Path(args.db).exists():
        db.initialize()
    store = TaskStore(
        db,
        aging_ms=args.aging_ms,
        default_lease_ms=getattr(args, "lease_ms", 30_000) or 30_000,
        log_events=not args.no_events,
        retry_policy=RetryPolicy(
            base_ms=getattr(args, "retry_base_ms", 200),
            max_ms=getattr(args, "retry_max_ms", 60_000),
        ),
    )
    return db, store


def _default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"


def _print(payload: object, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True, default=str))
    else:
        print(payload)


# ---------------------------------------------------------------------- commands


def cmd_init(args: argparse.Namespace) -> int:
    db, _ = _open_store(args)
    db.close()
    print(f"initialised {args.db}")
    return 0


def cmd_add(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        payload = json.loads(args.payload) if args.payload else {}
        deps = tuple(d.strip() for d in (args.deps or "").split(",") if d.strip())
        spec = TaskSpec(
            id=args.id,
            type=args.type,
            payload=payload,
            deps=deps,
            priority=args.priority,
            max_attempts=args.max_attempts,
            max_reclaims=args.max_reclaims,
            lease_ms=args.lease_ms,
            timeout_ms=args.timeout_ms,
            idempotency_key=args.idempotency_key,
            delay_ms=args.delay_ms,
        )
        created = store.add_task(spec)
        print(json.dumps({"id": spec.id, "created": created}))
        return 0
    finally:
        db.close()


def cmd_submit(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        raw = (
            sys.stdin.read()
            if args.file == "-"
            else Path(args.file).read_text(encoding="utf-8")
        )
        specs: list[TaskSpec] = []
        for lineno, line in enumerate(raw.splitlines(), 1):
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            try:
                specs.append(TaskSpec.from_json(line))
            except ValueError as exc:
                raise ValueError(f"line {lineno}: {exc}") from exc
        inserted = store.add_tasks(specs)
        print(json.dumps({"submitted": len(specs), "inserted": inserted}))
        return 0
    finally:
        db.close()


def cmd_run(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    external = None
    if not args.no_external:
        target = args.external or f"{args.db}.external"
        external = open_client(target, durability=args.external_durability)
    registry = default_registry()
    for spec in args.isolated_handler or []:
        type_name, sep, target = spec.partition("=")
        if not sep or not type_name.strip() or not target.strip():
            raise ValueError(
                f"--isolated-handler expects TYPE=module:function, got {spec!r}"
            )
        registry.register_isolated(type_name.strip(), target.strip())
    config = WorkerConfig(
        worker_id=args.worker_id or _default_worker_id(),
        threads=args.threads,
        batch=args.batch,
        lease_ms=args.lease_ms,
        heartbeat_ms=args.heartbeat_ms,
        reap_ms=args.reap_ms,
        poll_ms=args.poll_ms,
        task_timeout_ms=args.task_timeout_ms,
        types=(
            tuple(t.strip() for t in args.types.split(",") if t.strip())
            if args.types
            else None
        ),
        stop_when_idle=args.once,
        duration_ms=args.duration_ms,
        shutdown_grace_ms=args.shutdown_grace_ms,
    )
    worker = Worker(store, registry, config, external=external)
    try:
        stats = worker.run()
    finally:
        db.close()
    report = {"worker_id": config.worker_id, **stats.as_dict()}
    if args.stats_file:
        Path(args.stats_file).write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report))
    return 0


def cmd_stop(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        if args.clear:
            store.clear_shutdown(args.worker_id)
            print("cleared stop request")
        else:
            store.request_shutdown(args.worker_id)
            print("stop requested")
        return 0
    finally:
        db.close()


def _review_unknown(detail: dict) -> dict:
    """Build a read-only operator view; it cannot attest to the remote outcome."""
    state = detail["state"]
    attempts = [
        {
            "effect": item["effect"],
            "started_at_utc": datetime.fromtimestamp(item["started_at"] / 1000, UTC).isoformat(),
            # Only portable, deliberately recorded identifiers; not a raw request.
            "target": item["details"].get("target") if isinstance(item["details"], dict) else None,
            "content_key": item["details"].get("content_key")
            if isinstance(item["details"], dict) else None,
        }
        for item in detail["uncertain_effects"]
    ] if state == "unknown" else []
    return {
        "id": detail["id"],
        "state": state,
        "has_checkpoint": detail["has_checkpoint"],
        "attempted_effects": attempts,
        "guidance": {
            "one_verified_match": "Resolve as succeeded after checking the target service.",
            "confirmed_absent": "Retry only after verifying absence and ruling out a late write.",
            "multiple_or_inconclusive": "Leave unknown and notify an operator. Do not retry.",
        } if state == "unknown" else None,
    }


def cmd_status(args: argparse.Namespace) -> int:
    if args.review and not args.task:
        raise ValueError("--review requires --task")
    db, store = _open_store(args)
    try:
        if args.task:
            task = store.get_task(args.task)
            detail = task.to_dict()
            detail["has_checkpoint"] = store.has_checkpoint(args.task)
            detail["approvals"] = store.approvals(args.task)
            detail["uncertain_effects"] = store.uncertain_effects(args.task)
            _print(_review_unknown(detail) if args.review else detail, as_json=True)
            return 0
        counts = store.counts()
        running = [
            {
                "id": t.id,
                "owner": t.owner,
                "fencing_token": t.fencing_token,
                "lease_expires_at": t.lease_expires_at,
                "attempt": t.attempt,
            }
            for t in store.running()
        ]
        if args.json:
            _print({"counts": counts, "running": running}, as_json=True)
            return 0
        print("state            count")
        for state in (
            "pending",
            "running",
            "awaiting_approval",
            "unknown",
            "succeeded",
            "failed",
            "cancelled",
            "blocked",
        ):
            print(f"{state:<16} {counts.get(state, 0):>6}")
        print(f"{'total':<16} {counts.get('total', 0):>6}")
        if running:
            print(f"\nrunning ({len(running)}):")
            for row in running[: args.limit]:
                print(
                    f"  {row['id']:<24} owner={row['owner']} token={row['fencing_token']}"
                    f" expires={row['lease_expires_at']}"
                )
        return 0
    finally:
        db.close()


def cmd_events(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        events = store.events(task_id=args.task, since_seq=args.since, limit=args.limit)
        _print(events, as_json=True)
        return 0
    finally:
        db.close()


def cmd_cancel(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        outcome = store.cancel(args.id, cascade=args.cascade, reason=args.reason)
        print(json.dumps({"id": args.id, "outcome": outcome}))
        return 0
    finally:
        db.close()


def cmd_requeue(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        count = store.requeue(args.id, reason=args.reason, force=args.force)
        print(json.dumps({"id": args.id, "reset": count}))
        return 0
    finally:
        db.close()


def cmd_approve(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        approved = store.approve(args.id, args.action, reason=args.reason)
        print(json.dumps({"id": args.id, "action": args.action, "approved": approved}))
        return 0 if approved else 1
    finally:
        db.close()


def cmd_deny(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        denied = store.deny(args.id, args.action, reason=args.reason)
        print(json.dumps({"id": args.id, "action": args.action, "denied": denied}))
        return 0 if denied else 1
    finally:
        db.close()


def cmd_resolve(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        result = json.loads(args.result) if args.result else None
        state = store.resolve_unknown(
            args.id, outcome=args.outcome, result=result, reason=args.reason
        )
        print(json.dumps({"id": args.id, "state": state}))
        return 0
    finally:
        db.close()


def cmd_verify(args: argparse.Namespace) -> int:
    problems: list[dict[str, object]] = []
    report: dict[str, object] = {}
    if Path(args.db).exists():
        db, store = _open_store(args, create=False)
        try:
            problems.extend(store.verify())
        finally:
            db.close()
    else:
        # Verifying a mistyped path must not create an empty store and pass.
        problems.append({"kind": "task_db_missing", "path": str(args.db)})
    report["task_store_problems"] = problems
    if args.external:
        if not Path(args.external).exists():
            problems.append({"kind": "external_db_missing", "path": str(args.external)})
        else:
            service = ExternalService(args.external)
            try:
                audit = service.audit()
            finally:
                service.close()
            report["external_audit"] = audit
            if (
                audit["duplicate_effects"]
                or audit["ledger_drift"]
                or audit["missing_effects"]
                or audit["orphan_effects"]
            ):
                problems.append({"kind": "external_audit_failed"})
    report["ok"] = not problems
    _print(report, as_json=True)
    return 0 if not problems else 1


def cmd_wait(args: argparse.Namespace) -> int:
    db, store = _open_store(args)
    try:
        idle = store.wait_idle(timeout_ms=args.timeout_ms, poll_ms=args.poll_ms)
        print(json.dumps({"idle": idle, "counts": store.counts()}))
        return 0 if idle else 1
    finally:
        db.close()


def cmd_simulator(args: argparse.Namespace) -> int:
    if args.simulator_command == "serve":
        from crashflow.extserver import ExternalHTTPServer

        service = ExternalService(args.external_db, durability=args.external_durability)
        server = ExternalHTTPServer(service, host=args.host, port=args.port)
        print(f"serving {args.external_db} on {server.url}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:  # pragma: no cover - interactive
            pass
        finally:
            server.stop()
        return 0
    if args.simulator_command == "audit":
        service = ExternalService(args.external_db, durability=args.external_durability)
        try:
            _print(service.audit(), as_json=True)
        finally:
            service.close()
        return 0
    raise AssertionError("unreachable")  # pragma: no cover


# ----------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="crashflow", description=__doc__)
    parser.add_argument("--version", action="version", version=f"crashflow {__version__}")
    _add_common(parser)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="create the database and schema")
    _add_common(p)
    p.set_defaults(func=cmd_init)

    p = sub.add_parser("add", help="enqueue a single task")
    _add_common(p)
    p.add_argument("--id", required=True)
    p.add_argument("--type", required=True)
    p.add_argument("--payload", default="{}", help="JSON object")
    p.add_argument("--deps", default="", help="comma separated task ids")
    p.add_argument("--priority", type=int, default=0)
    p.add_argument("--max-attempts", type=int, default=3)
    p.add_argument("--max-reclaims", type=int, default=100)
    p.add_argument("--lease-ms", type=int, default=None)
    p.add_argument("--timeout-ms", type=int, default=None)
    p.add_argument("--delay-ms", type=int, default=0)
    p.add_argument("--idempotency-key", default=None)
    p.set_defaults(func=cmd_add)

    p = sub.add_parser("submit", help="enqueue tasks from a JSONL file ('-' for stdin)")
    _add_common(p)
    p.add_argument("--file", required=True)
    p.set_defaults(func=cmd_submit)

    p = sub.add_parser("run", help="run a worker until stopped")
    _add_common(p)
    p.add_argument("--worker-id", default=None)
    p.add_argument("--threads", type=int, default=1)
    p.add_argument("--batch", type=int, default=4)
    p.add_argument("--lease-ms", type=int, default=30_000)
    p.add_argument("--heartbeat-ms", type=int, default=None)
    p.add_argument("--reap-ms", type=int, default=1_000)
    p.add_argument("--poll-ms", type=int, default=20)
    p.add_argument("--task-timeout-ms", type=int, default=None)
    p.add_argument("--types", default=None, help="comma separated task types to accept")
    p.add_argument("--once", action="store_true", help="exit when nothing is left to do")
    p.add_argument("--duration-ms", type=int, default=None)
    p.add_argument("--shutdown-grace-ms", type=int, default=5_000)
    p.add_argument("--external", default=None, help="external service path or http(s) URL")
    p.add_argument("--no-external", action="store_true")
    p.add_argument("--external-durability", choices=("full", "normal", "off"), default="full")
    p.add_argument("--retry-base-ms", type=int, default=200)
    p.add_argument("--retry-max-ms", type=int, default=60_000)
    p.add_argument("--stats-file", default=None)
    p.add_argument(
        "--isolated-handler",
        action="append",
        default=[],
        metavar="TYPE=module:function",
        help="run TYPE in a killable child process via this importable handler (repeatable)",
    )
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("stop", help="ask workers to stop gracefully")
    _add_common(p)
    p.add_argument("--worker-id", default=None)
    p.add_argument("--clear", action="store_true", help="clear a previous stop request")
    p.set_defaults(func=cmd_stop)

    p = sub.add_parser("status", help="show task counts and running leases")
    _add_common(p)
    p.add_argument("--task", default=None)
    p.add_argument("--json", action="store_true")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--review", action="store_true", help="show operator review for --task")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("events", help="dump the event log")
    _add_common(p)
    p.add_argument("--task", default=None)
    p.add_argument("--since", type=int, default=0)
    p.add_argument("--limit", type=int, default=200)
    p.set_defaults(func=cmd_events)

    p = sub.add_parser("cancel", help="cancel a task")
    _add_common(p)
    p.add_argument("id")
    p.add_argument("--cascade", action="store_true", help="also cancel everything downstream")
    p.add_argument("--reason", default="cancelled by operator")
    p.set_defaults(func=cmd_cancel)

    p = sub.add_parser("requeue", help="reset a task and its dependents to pending")
    _add_common(p)
    p.add_argument("id")
    p.add_argument("--reason", default="requeued by operator")
    p.add_argument(
        "--force",
        action="store_true",
        help="allow resetting a running task (unsafe for in-flight non-idempotent effects)",
    )
    p.set_defaults(func=cmd_requeue)

    p = sub.add_parser("approve", help="grant a pending approval request")
    _add_common(p)
    p.add_argument("id")
    p.add_argument("action")
    p.add_argument("--reason", default=None)
    p.set_defaults(func=cmd_approve)

    p = sub.add_parser("deny", help="refuse a pending approval request")
    _add_common(p)
    p.add_argument("id")
    p.add_argument("action")
    p.add_argument("--reason", default=None)
    p.set_defaults(func=cmd_deny)

    p = sub.add_parser(
        "resolve", help="apply a human decision to a task with an unknown external outcome"
    )
    _add_common(p)
    p.add_argument("id")
    p.add_argument("--outcome", required=True, choices=("succeeded", "failed", "retry"))
    p.add_argument("--result", default=None, help="JSON result for --outcome succeeded")
    p.add_argument("--reason", default=None)
    p.set_defaults(func=cmd_resolve)

    p = sub.add_parser("verify", help="check store invariants and the external ledger")
    _add_common(p)
    p.add_argument("--external", default=None)
    p.set_defaults(func=cmd_verify)

    p = sub.add_parser("wait", help="block until no task is pending or running")
    _add_common(p)
    p.add_argument("--timeout-ms", type=int, default=60_000)
    p.add_argument("--poll-ms", type=int, default=50)
    p.set_defaults(func=cmd_wait)

    p = sub.add_parser("simulator", help="external service simulator")
    p.add_argument("--external-db", default="external.db")
    p.add_argument("--external-durability", choices=("full", "normal", "off"), default="full")
    sim = p.add_subparsers(dest="simulator_command", required=True)
    serve = sim.add_parser("serve", help="run the simulator over HTTP")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8099)
    sim.add_parser("audit", help="print the simulator audit")
    p.set_defaults(func=cmd_simulator)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    for key, value in _COMMON_DEFAULTS.items():
        if not hasattr(args, key):
            setattr(args, key, value)
    logging.basicConfig(
        level=getattr(logging, args.log_level, logging.WARNING),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        return int(args.func(args))
    except KeyboardInterrupt:  # pragma: no cover - interactive
        print("interrupted", file=sys.stderr)
        return 130
    except CrashFlowError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except sqlite3.Error as exc:
        print(f"database error: {exc}", file=sys.stderr)
        return 2
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
