"""The object a task handler receives: lease awareness, timing and external calls."""

from __future__ import annotations

import threading
import time
from typing import Any

from crashflow.errors import HandlerError, LeaseLost, TaskCancelled
from crashflow.external import ExternalClient


class LeaseState:
    """Local, thread-safe mirror of one lease's fate.

    The worker updates this from its heartbeat thread; the handler observes it
    through :meth:`check`. Keeping it in memory avoids a database read on every
    cooperative cancellation point.
    """

    __slots__ = ("task_id", "fencing_token", "_lost", "_cancel", "_lock")

    def __init__(self, task_id: str, fencing_token: int) -> None:
        self.task_id = task_id
        self.fencing_token = fencing_token
        self._lost = False
        self._cancel = False
        self._lock = threading.Lock()

    def mark_lost(self) -> None:
        with self._lock:
            self._lost = True

    def mark_cancel_requested(self) -> None:
        with self._lock:
            self._cancel = True

    @property
    def lost(self) -> bool:
        with self._lock:
            return self._lost

    @property
    def cancel_requested(self) -> bool:
        with self._lock:
            return self._cancel

    def check(self) -> None:
        """Raise if this lease must stop, in the order the worker cares about.

        Lease loss wins over cancellation: once the token is stale the handler
        has no right to write anything, including a cancellation acknowledgement.
        """
        with self._lock:
            lost, cancel = self._lost, self._cancel
        if lost:
            raise LeaseLost(f"lease for task {self.task_id!r} was lost")
        if cancel:
            raise TaskCancelled(f"task {self.task_id!r} was cancelled")


class ExecutionContext:
    """Everything a handler may legitimately do."""

    __slots__ = (
        "task_id",
        "task_type",
        "payload",
        "attempt",
        "runs",
        "fencing_token",
        "idempotency_key",
        "worker_id",
        "lease_ms",
        "lease",
        "notes",
        "_external",
        "_clock",
    )

    def __init__(
        self,
        *,
        task_id: str,
        task_type: str,
        payload: dict,
        attempt: int,
        runs: int,
        fencing_token: int,
        idempotency_key: str,
        worker_id: str,
        lease_ms: int,
        lease: LeaseState,
        external: ExternalClient | None = None,
        clock: Any = None,
    ) -> None:
        self.task_id = task_id
        self.task_type = task_type
        self.payload = payload
        self.attempt = attempt
        self.runs = runs
        self.fencing_token = fencing_token
        self.idempotency_key = idempotency_key
        self.worker_id = worker_id
        self.lease_ms = lease_ms
        self.lease = lease
        self.notes: dict[str, Any] = {}
        self._external = external
        self._clock = clock

    # ------------------------------------------------------------- liveness

    def check(self) -> None:
        """Cooperative cancellation point. Handlers must call it regularly."""
        self.lease.check()

    def sleep(self, ms: int, *, chunk_ms: int = 50) -> None:
        """Sleep in chunks so cancellation and lease loss are noticed promptly."""
        if ms <= 0:
            self.check()
            return
        deadline = time.monotonic() + ms / 1000.0
        while True:
            self.check()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(chunk_ms / 1000.0, remaining))

    def now_ms(self) -> int:
        if self._clock is not None:
            return int(self._clock.now_ms())
        return int(time.time() * 1000)

    def note(self, key: str, value: Any) -> None:
        self.notes[key] = value

    # -------------------------------------------------------------- external

    def call_external(
        self, operation: str, params: dict | None = None, *, suffix: str = ""
    ) -> dict:
        """Invoke the external service under this lease's identity.

        The idempotency key comes from the task row, **not** from the attempt
        number, so a retry after a crash reuses the key the receiver already
        committed and the effect is not applied twice. ``suffix`` lets one task
        perform several distinct operations without colliding on one key.
        """
        self.check()
        if self._external is None:
            raise HandlerError("this worker has no external client configured")
        key = f"{self.idempotency_key}#{suffix}" if suffix else self.idempotency_key
        return self._external.call(
            idempotency_key=key,
            fencing_token=self.fencing_token,
            operation=operation,
            params=params or {},
        )
