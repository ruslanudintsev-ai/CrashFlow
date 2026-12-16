"""The object a task handler receives: lease awareness, timing and external calls."""

from __future__ import annotations

import json
import threading
import time
from typing import TYPE_CHECKING, Any

from crashflow.errors import (
    ApprovalDenied,
    ApprovalPending,
    HandlerError,
    LeaseLost,
    TaskCancelled,
)
from crashflow.external import ExternalClient

if TYPE_CHECKING:  # pragma: no cover
    from crashflow.store import TaskStore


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
        "state",
        "_external",
        "_clock",
        "_store",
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
        store: TaskStore | None = None,
        checkpoint: Any = None,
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
        # Intermediate state restored from the last durable checkpoint (``{}``
        # on the first run). Mutate it and call :meth:`save_state` at safe
        # points; a reclaimed or resumed attempt gets the last saved copy.
        self.state = {} if checkpoint is None else checkpoint
        self._external = external
        self._clock = clock
        self._store = store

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

    # ---------------------------------------------------------- durable state

    def save_state(self, state: Any = None) -> None:
        """Persist intermediate state under this lease.

        ``state`` replaces :attr:`state` when given; otherwise the current
        :attr:`state` object is saved. Checkpoints survive lease expiry, worker
        crashes and retries, and are deleted when the task reaches a terminal
        state. If the lease was lost this raises :class:`LeaseLost` so the
        handler stops instead of continuing on a stale token.
        """
        if state is not None:
            self.state = state
        if self._store is None:
            raise HandlerError("checkpointing requires a handler context bound to a store")
        try:
            saved = self._store.save_checkpoint(
                self.task_id,
                self.fencing_token,
                self.state,
                worker_id=self.worker_id,
            )
        except (TypeError, ValueError) as exc:
            raise HandlerError(f"checkpoint is not JSON-serialisable: {exc}") from exc
        if not saved:
            self.lease.mark_lost()
            raise LeaseLost(f"lease for task {self.task_id!r} was lost while saving state")

    # ------------------------------------------------------ external effects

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

    def begin_uncertain_effect(
        self, effect: str, details: dict | None = None
    ) -> None:
        """Mark a non-idempotent external action as *about to be attempted*.

        Pair every call with :meth:`end_uncertain_effect` once the outcome is
        known (the action either definitely happened or definitely did not).
        While a marker is open, losing the lease for any reason — process kill,
        timeout, shutdown, fencing — moves the task to ``unknown`` instead of
        retrying it, because the action may already have taken effect outside
        CrashFlow's control. CrashFlow cannot undo it; a human or a
        reconciliation step decides via :meth:`TaskStore.resolve_unknown`.
        """
        self.check()
        if self._store is None:
            raise HandlerError("uncertain effects require a handler context bound to a store")
        try:
            began = self._store.begin_uncertain_effect(
                self.task_id,
                self.fencing_token,
                effect,
                details=details,
                worker_id=self.worker_id,
            )
        except (TypeError, ValueError, RecursionError) as exc:
            raise HandlerError(str(exc)) from exc
        if not began:
            self.lease.mark_lost()
            raise LeaseLost(
                f"lease for task {self.task_id!r} was lost while marking effect {effect!r}"
            )

    def end_uncertain_effect(self, effect: str, state: Any = None) -> None:
        """Close the marker opened by :meth:`begin_uncertain_effect`.

        Call it only after the external outcome is confirmed (applied, or
        definitively rejected before applying). Pass the confirmed intermediate
        state (replacing :attr:`state`) so that closing the marker and saving
        the checkpoint are one atomic fenced write: a crash can then never land
        between "the action succeeded" and "the checkpoint records it".
        """
        self.check()
        if self._store is None:
            raise HandlerError("uncertain effects require a handler context bound to a store")
        has_state = state is not None
        if has_state:
            try:
                json.dumps(state, separators=(",", ":"), sort_keys=True, default=str)
            except (TypeError, ValueError, RecursionError) as exc:
                raise HandlerError(f"checkpoint is not JSON-serialisable: {exc}") from exc
        try:
            ended = self._store.end_uncertain_effect(
                self.task_id,
                self.fencing_token,
                effect,
                **({"checkpoint": state} if has_state else {}),
                worker_id=self.worker_id,
            )
        except (TypeError, ValueError, RecursionError) as exc:
            raise HandlerError(str(exc)) from exc
        if not ended:
            self.lease.mark_lost()
            raise LeaseLost(
                f"lease for task {self.task_id!r} was lost while closing effect {effect!r}"
            )
        if has_state:
            self.state = state

    # ------------------------------------------------------------- approvals

    def require_approval(self, action: str, details: dict | None = None) -> None:
        """Block the action until a human approves it.

        On first call the task is parked in ``awaiting_approval``, the worker
        slot is released and :class:`ApprovalPending` unwinds the handler. After
        :meth:`TaskStore.approve` the task is claimed again (possibly by another
        worker) and calls to ``require_approval`` for the same ``action`` return
        immediately. A refusal raises :class:`ApprovalDenied`. Omitted
        ``details`` is canonicalised to ``{}`` and is always part of the
        binding compared against the stored approval.
        """
        self.check()
        if self._store is None:
            raise HandlerError("approvals require a handler context bound to a store")
        details = details or {}
        decision = self._store.approval_decision(
            self.task_id,
            action,
            details=details,
            fencing_token=self.fencing_token,
        )
        if decision == "approved":
            return
        if decision == "denied":
            raise ApprovalDenied(action)
        if not self._store.request_approval(
            self.task_id,
            self.fencing_token,
            action,
            details=details,
            requested_by=self.worker_id,
            worker_id=self.worker_id,
        ):
            self.lease.mark_lost()
            raise LeaseLost(
                f"lease for task {self.task_id!r} was lost while requesting approval"
            )
        raise ApprovalPending(action)
