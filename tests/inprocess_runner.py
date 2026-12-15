"""Test helper: run an in-process worker with a test handler until killed.

Used by crash tests that terminate the whole worker process with
``Popen.kill()`` while a handler owns an external action. Not part of the
CrashFlow package.
"""

from __future__ import annotations

import argparse

from crashflow.db import Database
from crashflow.handlers import HandlerRegistry, load_handler
from crashflow.store import TaskStore
from crashflow.worker import Worker, WorkerConfig


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", required=True)
    parser.add_argument("--worker-id", default="inproc-runner")
    parser.add_argument("--handler-name", default="browser")
    parser.add_argument("--handler-target", default="tests.agent_handlers:browser_publish")
    parser.add_argument("--lease-ms", type=int, default=2_000)
    parser.add_argument("--heartbeat-ms", type=int, default=100)
    parser.add_argument("--shutdown-grace-ms", type=int, default=200)
    args = parser.parse_args()

    database = Database(args.db, busy_timeout_ms=10_000)
    database.initialize()
    store = TaskStore(database, default_lease_ms=args.lease_ms)
    registry = HandlerRegistry()
    registry.register(args.handler_name, load_handler(args.handler_target))
    config = WorkerConfig(
        worker_id=args.worker_id,
        threads=1,
        batch=1,
        lease_ms=args.lease_ms,
        heartbeat_ms=args.heartbeat_ms,
        reap_ms=100,
        shutdown_grace_ms=args.shutdown_grace_ms,
        install_signal_handlers=False,
    )
    worker = Worker(store, registry, config)
    try:
        worker.run()
    finally:
        database.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
