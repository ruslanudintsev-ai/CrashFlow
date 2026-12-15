"""Shared helpers: deterministic in-process drains and real subprocess workers."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path

from crashflow.clock import Clock, ManualClock
from crashflow.external import ExternalClient
from crashflow.handlers import HandlerRegistry
from crashflow.models import TaskSpec
from crashflow.store import TaskStore
from crashflow.worker import Worker, WorkerConfig, WorkerStats

REPO_ROOT = Path(__file__).resolve().parents[1]


def spec(
    task_id: str,
    task_type: str = "noop",
    *,
    deps: Sequence[str] = (),
    priority: int = 0,
    payload: dict | None = None,
    **kwargs,
) -> TaskSpec:
    return TaskSpec(
        id=task_id,
        type=task_type,
        payload=payload or {},
        deps=tuple(deps),
        priority=priority,
        **kwargs,
    )


def drain(
    store: TaskStore,
    registry: HandlerRegistry,
    *,
    worker_id: str = "w1",
    external: ExternalClient | None = None,
    clock: Clock | None = None,
    max_rounds: int = 2_000,
    step_ms: int = 1_000,
    reclaim: bool = True,
    **config_kwargs,
) -> WorkerStats:
    """Run a single-threaded worker until the graph is idle.

    With a :class:`ManualClock` the loop is fully deterministic: whenever nothing
    is claimable it advances time by ``step_ms``, which is what unblocks
    exponential backoff and lease expiry without real sleeping.
    """
    config = WorkerConfig(
        worker_id=worker_id,
        threads=1,
        batch=1,
        heartbeat_ms=10**9,  # never fire during a drain
        reap_ms=10**9,
        install_signal_handlers=False,
        **config_kwargs,
    )
    worker = Worker(store, registry, config, external=external, clock=clock)
    for _ in range(max_rounds):
        if store.is_idle():
            break
        if worker.run_once() == 0:
            if reclaim:
                store.reclaim_expired()
            if isinstance(clock, ManualClock):
                clock.advance(step_ms)
            else:
                time.sleep(0.01)
    return worker.stats


def wait_for(
    predicate: Callable[[], bool],
    *,
    timeout: float = 20.0,
    interval: float = 0.05,
    what: str = "condition",
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}")


def spawn_worker(
    db_path: str | os.PathLike[str],
    *,
    worker_id: str,
    external: str | None = None,
    extra: Sequence[str] = (),
    python: str | None = None,
    stderr_path: str | os.PathLike[str] | None = None,
) -> subprocess.Popen:
    """Start a real ``python -m crashflow run`` process."""
    env = os.environ.copy()
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(REPO_ROOT) + (os.pathsep + existing if existing else "")
    cmd = [
        python or sys.executable,
        "-m",
        "crashflow",
        "run",
        "--db",
        str(db_path),
        "--worker-id",
        worker_id,
        "--log-level",
        "ERROR",
    ]
    if external is not None:
        cmd += ["--external", external]
    cmd += list(extra)
    # The file must stay open for the lifetime of the child process.
    stderr = open(stderr_path, "wb") if stderr_path else subprocess.DEVNULL  # noqa: SIM115
    return subprocess.Popen(
        cmd,
        env=env,
        cwd=str(REPO_ROOT),
        stdout=subprocess.DEVNULL,
        stderr=stderr,
    )


def terminate(process: subprocess.Popen, *, timeout: float = 10.0) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:  # pragma: no cover - stubborn process
        process.kill()
        process.wait(timeout=timeout)


def pid_alive(pid: int) -> bool:
    """Cross-platform check whether an OS process id is still running."""
    if sys.platform == "win32":
        result = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        return str(pid) in result.stdout
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # pragma: no cover - belongs to another user
        return True
    return True
