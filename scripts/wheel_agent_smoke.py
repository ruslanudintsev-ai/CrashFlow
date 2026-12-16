"""Offline agent API smoke test for a built CrashFlow wheel.

Run this with the wheel's virtualenv Python from outside the repository so
imports prove the installed artifact contains the public agent integration API.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import crashflow
from crashflow import (
    Database,
    HandlerRegistry,
    TaskSpec,
    TaskState,
    TaskStore,
    UncertainOutcome,
    Worker,
    WorkerConfig,
)


def main() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    imported_from = Path(crashflow.__file__).resolve()
    if imported_from.is_relative_to(repo_root):
        raise AssertionError(f"imported CrashFlow from checkout: {imported_from}")

    with tempfile.TemporaryDirectory(prefix="crashflow-wheel-agent-") as tmp:
        database = Database(Path(tmp) / "agent.sqlite3")
        database.initialize()
        store = TaskStore(database)

        def publish(ctx):
            ctx.save_state({"stage": "prepared", "cursor": 2})
            ctx.begin_uncertain_effect("publish", {"item": "offline-demo"})
            raise UncertainOutcome("simulated lost response", {"item": "offline-demo"})

        registry = HandlerRegistry()
        registry.register("agent", publish)
        assert store.add_task(TaskSpec(id="offline-agent-task", type="agent"))

        worker = Worker(
            store,
            registry,
            WorkerConfig(worker_id="wheel-smoke", install_signal_handlers=False),
        )
        assert worker.run_once() == 1

        task = store.get_task("offline-agent-task")
        assert task.state == TaskState.UNKNOWN, task.state
        assert store.load_checkpoint(task.id) == {"stage": "prepared", "cursor": 2}
        effects = store.uncertain_effects(task.id)
        assert len(effects) == 1 and effects[0]["effect"] == "publish", effects

        resolved = store.resolve_unknown(
            task.id,
            outcome="succeeded",
            result={"verified": True},
            reason="offline smoke verification",
        )
        assert resolved == "succeeded", resolved
        task = store.get_task(task.id)
        assert task.state == TaskState.SUCCEEDED, task.state
        assert task.result == {"verified": True}, task.result
        assert store.load_checkpoint(task.id) == {}
        assert store.uncertain_effects(task.id) == []

        database.close()
        print(f"agent wheel smoke passed (imported {imported_from})")


if __name__ == "__main__":
    main()
