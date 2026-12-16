"""Worker process: claim, execute, heartbeat, and recover peers.

Thread layout inside one worker process
---------------------------------------
* **main thread** - the claim loop. It is the only thread that starts new work,
  which keeps the "how much may I take?" decision trivially correct.
* **N executor threads** - run handlers. Daemon threads, so a handler that
  ignores cancellation can never keep the process alive.
* **heartbeat thread** - renews leases, observes cancellation, enforces the
  per-task handler timeout.
* **reaper thread** - reclaims leases whose owner died. Every worker reaps, so
  recovery does not depend on a single privileged process.

A worker never assumes its writes succeed. Every mutation is fenced by the
fencing token, so the worst case - a lease lost between the handler returning
and the completion being written - costs one retry and, because the external
idempotency key is stable, no duplicated external effect.
"""

from __future__ import annotations

import json
import logging
import queue
import signal
import subprocess
import threading
import time
from dataclasses import dataclass, field
from typing import Any

from crashflow.clock import Clock
from crashflow.context import ExecutionContext, LeaseState
from crashflow.errors import (
    ApprovalDenied,
    ApprovalPending,
    HandlerError,
    LeaseLost,
    PermanentError,
    TaskCancelled,
    UncertainOutcome,
)
from crashflow.external import ExternalClient
from crashflow.handlers import HandlerRegistry
from crashflow.isolate import (
    build_child_argv,
    child_env,
    error_payload,
    exception_from_error,
)
from crashflow.models import ClaimedTask
from crashflow.store import TaskStore

log = logging.getLogger("crashflow.worker")

_SENTINEL = object()


@dataclass(slots=True)
class WorkerConfig:
    worker_id: str
    threads: int = 1
    batch: int = 4
    lease_ms: int = 30_000
    heartbeat_ms: int | None = None
    reap_ms: int = 1_000
    poll_ms: int = 20
    max_idle_wait_ms: int = 250
    task_timeout_ms: int | None = None
    types: tuple[str, ...] | None = None
    stop_when_idle: bool = False
    duration_ms: int | None = None
    shutdown_grace_ms: int = 5_000
    checkpoint_ms: int = 5_000
    install_signal_handlers: bool = True

    def __post_init__(self) -> None:
        if self.threads < 1:
            raise ValueError("threads must be >= 1")
        if self.batch < 1:
            raise ValueError("batch must be >= 1")
        if self.lease_ms < 1:
            raise ValueError("lease_ms must be >= 1")
        if self.heartbeat_ms is None:
            self.heartbeat_ms = max(1, self.lease_ms // 3)
        if self.heartbeat_ms < 1:
            raise ValueError("heartbeat_ms must be >= 1")
        if self.task_timeout_ms is not None and self.task_timeout_ms < 1:
            raise ValueError("task_timeout_ms must be >= 1")
        if self.types is not None:
            self.types = tuple(self.types)


@dataclass(slots=True)
class WorkerStats:
    claimed: int = 0
    completed: int = 0
    failed: int = 0
    cancelled: int = 0
    paused: int = 0
    unknown: int = 0
    fenced_out: int = 0
    lease_lost: int = 0
    timeouts: int = 0
    reclaims: int = 0
    released: int = 0
    claim_errors: int = 0
    heartbeat_errors: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "claimed": self.claimed,
            "completed": self.completed,
            "failed": self.failed,
            "cancelled": self.cancelled,
            "paused": self.paused,
            "unknown": self.unknown,
            "fenced_out": self.fenced_out,
            "lease_lost": self.lease_lost,
            "timeouts": self.timeouts,
            "reclaims": self.reclaims,
            "released": self.released,
            "claim_errors": self.claim_errors,
            "heartbeat_errors": self.heartbeat_errors,
        }


@dataclass(slots=True)
class _Inflight:
    claim: ClaimedTask
    lease: LeaseState
    started_monotonic: float
    timeout_ms: int | None
    timed_out: bool = False


@dataclass(slots=True)
class _Slots:
    """Mutable counters that need a lock."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    inflight: dict[str, _Inflight] = field(default_factory=dict)


class Worker:
    """One worker process."""

    def __init__(
        self,
        store: TaskStore,
        registry: HandlerRegistry,
        config: WorkerConfig,
        *,
        external: ExternalClient | None = None,
        clock: Clock | None = None,
    ) -> None:
        self.store = store
        self.registry = registry
        self.config = config
        self.external = external
        self.clock = clock or Clock()
        self.stats = WorkerStats()
        self._stop = threading.Event()
        self._queue: queue.Queue[Any] = queue.Queue()
        self._state = _Slots()
        self._threads: list[threading.Thread] = []
        self._stopped_by_signal = False

    # ------------------------------------------------------------------- public

    @property
    def stopped_by_signal(self) -> bool:
        return self._stopped_by_signal

    def stop(self) -> None:
        """Request a graceful stop from another thread."""
        self._stop.set()

    def run(self) -> WorkerStats:
        started = time.monotonic()
        deadline = (
            started + self.config.duration_ms / 1000.0
            if self.config.duration_ms is not None
            else None
        )
        self._install_signal_handlers()
        self._start_threads()
        try:
            self._claim_loop(deadline)
        finally:
            self._shutdown()
        return self.stats

    def run_once(self) -> int:
        """Claim one batch and execute it inline. Returns tasks processed.

        Intended for tests and for ``--once`` style scripting. Execution is
        inline, but heartbeat, task timeout, cancellation/lease-loss polling and
        the reaper run for the duration of the call, so configured timeouts and
        force-kill of isolated children behave the same as under :meth:`run`.
        """
        free = max(0, self.config.threads - len(self._state.inflight))
        if free <= 0:
            return 0
        # Reap before claiming so expired leases from dead workers are recovered
        # even when this call would otherwise have nothing claimable, matching
        # the reaper that runs under ``run()``.
        self.stats.reclaims += self.store.reclaim_expired()
        claims = self.store.claim(
            self.config.worker_id,
            limit=min(self.config.batch, free),
            lease_ms=self.config.lease_ms,
            types=self.config.types,
        )
        if not claims:
            return 0
        items: list[_Inflight] = []
        for claim in claims:
            self.stats.claimed += 1
            items.append(self._track(claim))
        support_stop = threading.Event()
        support_threads: list[threading.Thread] = []
        for name, target in (
            ("heartbeat", self._heartbeat_loop),
            ("reaper", self._reaper_loop),
        ):
            thread = threading.Thread(
                target=target,
                args=(support_stop,),
                name=f"once-{name}",
                daemon=True,
            )
            thread.start()
            support_threads.append(thread)
        processed = 0
        try:
            for item in items:
                self._execute(item)
                processed += 1
            return processed
        finally:
            support_stop.set()
            for thread in support_threads:
                thread.join(timeout=1.0)
            for item in items:
                self._untrack(item.claim.id, item)

    # ------------------------------------------------------------------- threads

    def _start_threads(self) -> None:
        for index in range(self.config.threads):
            thread = threading.Thread(
                target=self._executor_loop, name=f"exec-{index}", daemon=True
            )
            thread.start()
            self._threads.append(thread)
        for name, target in (("heartbeat", self._heartbeat_loop), ("reaper", self._reaper_loop)):
            thread = threading.Thread(target=target, name=name, daemon=True)
            thread.start()
            self._threads.append(thread)

    def _install_signal_handlers(self) -> None:
        if not self.config.install_signal_handlers:
            return
        if threading.current_thread() is not threading.main_thread():
            return
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(sig, self._on_signal)
            except (ValueError, OSError, AttributeError):  # pragma: no cover - platform
                pass

    def _on_signal(self, signum: int, _frame: Any) -> None:  # pragma: no cover - signals
        self._stopped_by_signal = True
        log.info("worker %s received signal %s, draining", self.config.worker_id, signum)
        self._stop.set()

    # ---------------------------------------------------------------- claim loop

    def _claim_loop(self, deadline: float | None) -> None:
        idle_wait = self.config.poll_ms
        while not self._stop.is_set():
            if self.store.shutdown_requested(self.config.worker_id):
                log.info("worker %s observed a stop request", self.config.worker_id)
                return
            if deadline is not None and time.monotonic() > deadline:
                return

            free = self.config.threads - len(self._state.inflight)
            if free <= 0:
                self._stop.wait(self.config.poll_ms / 1000.0)
                continue

            try:
                claims = self.store.claim(
                    self.config.worker_id,
                    limit=min(self.config.batch, free),
                    lease_ms=self.config.lease_ms,
                    types=self.config.types,
                )
            except Exception as exc:  # keep the loop alive through DB pressure
                self.stats.claim_errors += 1
                log.warning("claim failed: %s", exc)
                self._stop.wait(min(1.0, idle_wait / 1000.0))
                continue

            if not claims:
                if (
                    self.config.stop_when_idle
                    and not self._state.inflight
                    and self.store.is_idle(types=self.config.types)
                ):
                    return
                self._stop.wait(idle_wait / 1000.0)
                idle_wait = min(idle_wait * 2, self.config.max_idle_wait_ms)
                continue

            idle_wait = self.config.poll_ms
            for claim in claims:
                self.stats.claimed += 1
                self._queue.put(self._track(claim))

    def _track(self, claim: ClaimedTask) -> _Inflight:
        inflight = _Inflight(
            claim=claim,
            lease=LeaseState(claim.id, claim.fencing_token),
            started_monotonic=time.monotonic(),
            timeout_ms=claim.timeout_ms
            if claim.timeout_ms is not None
            else self.config.task_timeout_ms,
        )
        with self._state.lock:
            self._state.inflight[claim.id] = inflight
        return inflight

    def _untrack(self, task_id: str, inflight: _Inflight) -> None:
        # A stale handler from an earlier attempt can outlive the task being
        # re-claimed by this same worker; removing by id alone would drop the
        # fresh attempt's tracking (and with it its lease renewal).
        with self._state.lock:
            if self._state.inflight.get(task_id) is inflight:
                self._state.inflight.pop(task_id, None)

    def _snapshot(self) -> list[_Inflight]:
        with self._state.lock:
            return list(self._state.inflight.values())

    # ----------------------------------------------------------------- execution

    def _executor_loop(self) -> None:
        while True:
            item = self._queue.get()
            if item is _SENTINEL:
                return
            try:
                self._execute(item)
            except Exception:  # pragma: no cover - defensive
                log.exception("executor failed for %s", item.claim.id)

    def _execute(self, inflight: _Inflight) -> None:
        claim = inflight.claim
        worker_id = self.config.worker_id
        try:
            target = self.registry.isolated_target(claim.type)
            ctx: ExecutionContext | None = None
            handler = None
            if target is None:
                try:
                    handler = self.registry.get(claim.type)
                except HandlerError as exc:
                    # An unknown task type will never become known; fail it for good.
                    self.stats.failed += 1
                    self.store.fail(
                        claim.id,
                        claim.fencing_token,
                        str(exc),
                        permanent=True,
                        worker_id=worker_id,
                    )
                    return
                ctx = ExecutionContext(
                    task_id=claim.id,
                    task_type=claim.type,
                    payload=claim.payload,
                    attempt=claim.attempt,
                    runs=claim.runs,
                    fencing_token=claim.fencing_token,
                    idempotency_key=claim.idempotency_key,
                    worker_id=worker_id,
                    lease_ms=claim.lease_ms,
                    lease=inflight.lease,
                    external=self.external,
                    clock=self.clock,
                    store=self.store,
                    checkpoint=claim.checkpoint,
                )
            try:
                if target is not None:
                    result = self._run_isolated(inflight, target)
                else:
                    result = handler(ctx)  # type: ignore[misc]
            except LeaseLost:
                # Our token is stale. Writing anything would be rejected; the
                # task is already owned by somebody else (or parked as unknown
                # by the reaper if a non-idempotent effect was in flight).
                self.stats.lease_lost += 1
                return
            except TaskCancelled:
                # Includes ApprovalDenied: a refused approval is final.
                self.stats.cancelled += 1
                self.store.cancel_running(claim.id, claim.fencing_token, worker_id=worker_id)
                return
            except ApprovalPending:
                # request_approval already moved the task to awaiting_approval
                # and released the lease; the worker slot is free again.
                inflight.lease.mark_lost()
                self.stats.paused += 1
                return
            except UncertainOutcome as exc:
                # The handler itself declared that an external action may or may
                # not have happened. Never retry blindly: park for reconciliation.
                # ``exc.details`` is intentionally not copied into the event log.
                inflight.lease.mark_lost()
                self._park_unknown_after_error(claim, worker_id, str(exc))
                return
            except PermanentError as exc:
                self.stats.failed += 1
                self.store.fail(
                    claim.id,
                    claim.fencing_token,
                    f"{type(exc).__name__}: {exc}",
                    permanent=True,
                    worker_id=worker_id,
                )
                return
            except Exception as exc:
                self.stats.failed += 1
                self.store.fail(
                    claim.id,
                    claim.fencing_token,
                    f"{type(exc).__name__}: {exc}",
                    worker_id=worker_id,
                )
                return

            if ctx is not None and ctx.notes and isinstance(result, dict):
                result = {**result, "_notes": ctx.notes}
            # Deliberately no client-side check of the lease here: the write is
            # authoritative, and only it can tell a lost lease from a
            # cancellation, both of which must leave an event behind.
            try:
                completed = self.store.complete(
                    claim.id, claim.fencing_token, result, worker_id=worker_id
                )
            except (TypeError, ValueError, RecursionError) as exc:
                # The handler returned something json.dumps cannot encode (a
                # circular structure, unsortable key types, ...). Retrying the
                # handler is the normal retry policy; what must not happen is
                # leaving the task running until the reclaim budget runs out.
                self.stats.failed += 1
                self.store.fail(
                    claim.id,
                    claim.fencing_token,
                    f"result is not JSON-serialisable: {exc}",
                    worker_id=worker_id,
                )
                return
            if completed:
                self.stats.completed += 1
            else:
                self.stats.fenced_out += 1
        finally:
            self._untrack(claim.id, inflight)

    def _park_unknown_after_error(
        self, claim: ClaimedTask, worker_id: str, reason: str
    ) -> None:
        parked = self.store.mark_unknown(
            claim.id,
            claim.fencing_token,
            reason,
            worker_id=worker_id,
            code="uncertain_outcome",
        )
        if parked:
            self.stats.unknown += 1
        else:
            self.stats.fenced_out += 1

    # --------------------------------------------------------- isolated handlers

    def _run_isolated(self, inflight: _Inflight, target: str) -> Any:
        """Run one handler in a child process and proxy its context calls.

        A reader thread feeds protocol lines into a queue so this loop can
        poll the lease every ~50 ms. That polling is what makes force-stop
        real: on timeout, cancellation or lease loss the child is killed with
        ``proc.kill()`` even if it is blocked inside a browser or network call.
        """
        claim = inflight.claim
        proc = subprocess.Popen(
            build_child_argv(target),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=None,
            text=True,
            encoding="utf-8",
            bufsize=1,
            env=child_env(),
        )
        lines: queue.Queue[Any] = queue.Queue()

        def _pump() -> None:
            try:
                if proc.stdout is not None:
                    for line in proc.stdout:
                        lines.put(line)
            except (OSError, ValueError):  # pragma: no cover - pipe closed on kill
                pass
            finally:
                lines.put(None)

        reader = threading.Thread(
            target=_pump, name=f"isolate-{claim.id}", daemon=True
        )
        reader.start()

        def _send(frame: dict) -> None:
            try:
                if proc.stdin is not None:
                    proc.stdin.write(json.dumps(frame, separators=(",", ":"), default=str) + "\n")
                    proc.stdin.flush()
            except (OSError, ValueError):  # pragma: no cover - child already gone
                pass

        try:
            while True:
                # Raises LeaseLost / TaskCancelled as soon as the heartbeat marks
                # this lease; the finally block then kills the child.
                inflight.lease.check()
                try:
                    line = lines.get(timeout=0.05)
                except queue.Empty:
                    if proc.poll() is not None and lines.empty():
                        raise HandlerError(
                            f"isolated handler {claim.type!r} exited with code"
                            f" {proc.returncode} before returning a result"
                        ) from None
                    continue
                if line is None:
                    rc = proc.wait(timeout=5)
                    raise HandlerError(
                        f"isolated handler {claim.type!r} exited with code {rc}"
                        " before returning a result"
                    )
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise HandlerError(
                        f"isolated handler produced invalid protocol output: {exc}"
                    ) from exc
                op = msg.get("op")
                if op == "hello":
                    _send(
                        {
                            "ok": True,
                            "meta": {
                                "task_id": claim.id,
                                "task_type": claim.type,
                                "payload": claim.payload,
                                "attempt": claim.attempt,
                                "runs": claim.runs,
                                "fencing_token": claim.fencing_token,
                                "idempotency_key": claim.idempotency_key,
                                "worker_id": self.config.worker_id,
                                "lease_ms": claim.lease_ms,
                                "checkpoint": claim.checkpoint,
                            },
                        }
                    )
                    continue
                if op == "result":
                    result = msg.get("result")
                    notes = msg.get("notes") or {}
                    if notes and isinstance(result, dict):
                        result = {**result, "_notes": notes}
                    return result
                if op == "error":
                    raise exception_from_error(
                        str(msg.get("error", "HandlerError")),
                        str(msg.get("message", "")),
                        details=msg.get("details"),
                        action=msg.get("action"),
                    )
                try:
                    if op == "call_external":
                        value = self._wait_external_call(inflight, proc, msg)
                    else:
                        value = self._isolated_request(inflight, msg)
                except LeaseLost:
                    # The fenced store call proved this attempt no longer owns
                    # the task: abort now and kill the child in ``finally``
                    # instead of telling it, so it cannot swallow the error and
                    # keep performing side effects.
                    raise
                except TaskCancelled as exc:
                    # Worker-side cancellation must also kill the child
                    # immediately; ApprovalDenied is a handler-visible decision
                    # raised by require_approval and is forwarded normally.
                    if not isinstance(exc, ApprovalDenied):
                        raise
                    _send({"ok": False, **error_payload(exc)})
                    continue
                except Exception as exc:
                    # Handler-side exceptions (external failures, approval
                    # requests, ...) travel back to the child so its own
                    # try/except sees them, exactly like in-process code.
                    _send({"ok": False, **error_payload(exc)})
                    continue
                _send({"ok": True, "value": value})
        finally:
            if proc.poll() is None:
                try:
                    proc.kill()
                except OSError:  # pragma: no cover - already reaped
                    pass
            try:
                proc.wait(timeout=5)
            except Exception:  # pragma: no cover - defensive
                pass
            for stream in (proc.stdin, proc.stdout):
                try:
                    if stream is not None:
                        stream.close()
                except OSError:  # pragma: no cover - defensive
                    pass
            reader.join(timeout=1.0)

    def _wait_external_call(
        self, inflight: _Inflight, proc: subprocess.Popen, msg: dict
    ) -> Any:
        """Proxy one external call without blocking the child's stop path.

        The call itself runs in a short-lived daemon thread; this loop keeps
        polling the lease every ~50 ms so timeout, cancellation or lease loss
        aborts the runner and kills the child even while the external client is
        slow or hung. A late result from the abandoned thread is discarded.
        """
        claim = inflight.claim
        inflight.lease.check()
        if self.external is None:
            raise HandlerError("this worker has no external client configured")
        suffix = str(msg.get("suffix", ""))
        key = f"{claim.idempotency_key}#{suffix}" if suffix else claim.idempotency_key
        operation = str(msg.get("operation", ""))
        params = msg.get("params") or {}
        outcome: queue.Queue[tuple[str, Any]] = queue.Queue(maxsize=1)

        def _call() -> None:
            try:
                outcome.put(
                    (
                        "ok",
                        self.external.call(
                            idempotency_key=key,
                            fencing_token=claim.fencing_token,
                            operation=operation,
                            params=params,
                        ),
                    )
                )
            except BaseException as exc:  # transferred back to the child
                outcome.put(("error", exc))

        threading.Thread(
            target=_call, name=f"external-{claim.id}", daemon=True
        ).start()
        while True:
            inflight.lease.check()
            if proc.poll() is not None and outcome.empty():
                raise HandlerError(
                    f"isolated handler {claim.type!r} exited with code"
                    f" {proc.returncode} while waiting for an external call"
                )
            try:
                kind, value = outcome.get(timeout=0.05)
                break
            except queue.Empty:
                continue
        if kind == "error":
            if isinstance(value, Exception):
                raise value
            raise HandlerError(f"external call failed: {type(value).__name__}: {value}")
        return value

    def _isolated_request(self, inflight: _Inflight, msg: dict) -> Any:
        claim = inflight.claim
        worker_id = self.config.worker_id
        op = msg.get("op")
        if op == "check":
            inflight.lease.check()
            return None
        if op == "save_state":
            if not self.store.save_checkpoint(
                claim.id, claim.fencing_token, msg.get("state"), worker_id=worker_id
            ):
                inflight.lease.mark_lost()
                raise LeaseLost(f"lease for task {claim.id!r} was lost")
            return None
        if op == "begin_effect":
            try:
                began = self.store.begin_uncertain_effect(
                    claim.id,
                    claim.fencing_token,
                    msg.get("effect"),
                    details=msg.get("details") or {},
                    worker_id=worker_id,
                )
            except (TypeError, ValueError, RecursionError) as exc:
                raise HandlerError(str(exc)) from exc
            if not began:
                inflight.lease.mark_lost()
                raise LeaseLost(f"lease for task {claim.id!r} was lost")
            return None
        if op == "end_effect":
            kwargs: dict[str, Any] = {}
            if "state" in msg:
                kwargs["checkpoint"] = msg.get("state")
            try:
                ended = self.store.end_uncertain_effect(
                    claim.id,
                    claim.fencing_token,
                    msg.get("effect"),
                    **kwargs,
                    worker_id=worker_id,
                )
            except (TypeError, ValueError, RecursionError) as exc:
                raise HandlerError(str(exc)) from exc
            if not ended:
                inflight.lease.mark_lost()
                raise LeaseLost(f"lease for task {claim.id!r} was lost")
            return None
        if op == "require_approval":
            inflight.lease.check()
            action = str(msg.get("action", ""))
            details = msg.get("details") or {}
            decision = self.store.approval_decision(
                claim.id,
                action,
                details=details,
                fencing_token=claim.fencing_token,
            )
            if decision == "approved":
                return None
            if decision == "denied":
                raise ApprovalDenied(action)
            if not self.store.request_approval(
                claim.id,
                claim.fencing_token,
                action,
                details=details,
                requested_by=worker_id,
                worker_id=worker_id,
            ):
                inflight.lease.mark_lost()
                raise LeaseLost(f"lease for task {claim.id!r} was lost")
            raise ApprovalPending(action)
        raise HandlerError(f"unknown isolated-handler request {op!r}")

    # ----------------------------------------------------------------- heartbeat

    def _heartbeat_loop(self, stop_event: threading.Event | None = None) -> None:
        interval = self.config.heartbeat_ms / 1000.0
        stop = stop_event or self._stop
        while not stop.wait(interval):
            try:
                self._heartbeat_once()
            except Exception as exc:  # pragma: no cover - defensive
                self.stats.heartbeat_errors += 1
                log.warning("heartbeat failed: %s", exc)

    def _heartbeat_once(self) -> None:
        items = self._snapshot()
        if not items:
            return
        leases = [(item.claim.id, item.claim.fencing_token) for item in items]
        result = self.store.heartbeat(self.config.worker_id, leases)
        # Mark the snapshot's own lease objects, not whatever is tracked by id
        # now: the task may have been requeued and re-claimed by this worker
        # while the heartbeat was in flight, and the stale token's verdict must
        # not abort the fresh attempt.
        by_id = {item.claim.id: item for item in items}
        for task_id in result.lost:
            self.stats.lease_lost += 1
            item = by_id.get(task_id)
            if item is not None:
                item.lease.mark_lost()
        for task_id in result.cancelled:
            item = by_id.get(task_id)
            if item is not None:
                item.lease.mark_cancel_requested()

        now = time.monotonic()
        for item in items:
            if item.timed_out or item.timeout_ms is None:
                continue
            if now - item.started_monotonic < item.timeout_ms / 1000.0:
                continue
            # Fail the task *first*: clearing the token fences the handler's
            # eventual completion, and marking the lease lost stops it at its
            # next cooperative check point. Mark the item timed out only after
            # the store call succeeded, so a transient database error is
            # retried on the next heartbeat instead of losing the timeout.
            self.store.fail(
                item.claim.id,
                item.claim.fencing_token,
                f"handler exceeded its {item.timeout_ms} ms timeout",
                worker_id=self.config.worker_id,
            )
            item.timed_out = True
            item.lease.mark_lost()
            self.stats.timeouts += 1

    # -------------------------------------------------------------------- reaper

    def _reaper_loop(self, stop_event: threading.Event | None = None) -> None:
        interval = self.config.reap_ms / 1000.0
        stop = stop_event or self._stop
        last_checkpoint = time.monotonic()
        while not stop.wait(interval):
            try:
                self.stats.reclaims += self.store.reclaim_expired()
            except Exception as exc:  # pragma: no cover - defensive
                log.warning("reaper failed: %s", exc)
            if (
                self.config.checkpoint_ms
                and time.monotonic() - last_checkpoint >= self.config.checkpoint_ms / 1000.0
            ):
                last_checkpoint = time.monotonic()
                self.store.db.checkpoint()

    # ------------------------------------------------------------------ shutdown

    def _shutdown(self) -> None:
        self._stop.set()
        grace_deadline = time.monotonic() + self.config.shutdown_grace_ms / 1000.0
        while self._state.inflight and time.monotonic() < grace_deadline:
            time.sleep(0.02)

        remaining = self._snapshot()
        if remaining:
            try:
                self.stats.released += self.store.release(
                    self.config.worker_id,
                    [(item.claim.id, item.claim.fencing_token) for item in remaining],
                )
            except Exception as exc:  # pragma: no cover - defensive
                log.warning("release failed during shutdown: %s", exc)
            # release() gave the leases back (or parked tasks whose external
            # effect is uncertain); marking the local mirrors lost stops
            # in-process handlers at their next check and makes the isolated
            # runner kill its child processes instead of lingering.
            for item in remaining:
                item.lease.mark_lost()

        for _ in range(self.config.threads):
            self._queue.put(_SENTINEL)
        for thread in self._threads:
            thread.join(timeout=1.0)
        self._threads.clear()
