"""Transactional task store.

This module is the only place that mutates the task tables. Every public method
is a single SQLite transaction, re-entrant, and fenced by ``fencing_token``
whenever a worker writes on behalf of a lease it holds.

Concurrency model
-----------------
* A claim is ``BEGIN IMMEDIATE`` + select + conditional update. SQLite's write
  lock serialises all 16 processes, so two workers can never obtain the same
  task, and the conditional ``WHERE state='pending' AND pending_deps=0`` clause
  is a second, independent guard.
* Every worker-originated write carries ``WHERE fencing_token = :token``. When a
  lease has been revoked and re-issued, the previous holder's writes match zero
  rows, are reported as *fenced out*, and never corrupt the new owner's state.
* ``pending_deps`` is a denormalised counter so that "is this task runnable?" is
  an index lookup instead of a join. It is maintained inside the same
  transaction as the dependency's state change and can be rebuilt at any time by
  :meth:`TaskStore.verify`.
"""

from __future__ import annotations

import json
import random
import sqlite3
import time
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

from crashflow.clock import Clock
from crashflow.db import Database
from crashflow.errors import (
    CorruptState,
    CycleDetected,
    DuplicateTask,
    InvalidTask,
    TaskNotFound,
)
from crashflow.graph import find_cycle, reachable
from crashflow.models import ClaimedTask, TaskRow, TaskSpec, TaskState
from crashflow.retry import RetryPolicy

_SQLITE_MAX_VARIABLES = 900

# Distinguishes "argument not supplied" from an explicit value such as ``{}``.
_UNSET: Any = object()

# States from which a dependency can never succeed again. A task waiting on
# one of these can never become runnable, so it must be blocked, not pending.
_DEAD_STATES = frozenset({"failed", "cancelled", "blocked"})


def _chunks(items: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, default=str)


@dataclass(slots=True)
class HeartbeatResult:
    """Outcome of one heartbeat round for a set of held leases."""

    renewed: set[str] = field(default_factory=set)
    lost: set[str] = field(default_factory=set)
    cancelled: set[str] = field(default_factory=set)


class TaskStore:
    """All task persistence and state transitions."""

    def __init__(
        self,
        db: Database,
        *,
        clock: Clock | None = None,
        retry_policy: RetryPolicy | None = None,
        aging_ms: int = 1_000,
        default_lease_ms: int = 30_000,
        log_events: bool = True,
        rng: random.Random | None = None,
    ) -> None:
        self.db = db
        self.clock = clock or Clock()
        self.retry_policy = retry_policy or RetryPolicy()
        self.aging_ms = max(1, int(aging_ms))
        self.default_lease_ms = int(default_lease_ms)
        self.log_events = log_events
        self._rng = rng or random.Random()

    # ------------------------------------------------------------------ events

    def _event(
        self,
        conn: sqlite3.Connection,
        now: int,
        event: str,
        task_id: str | None = None,
        worker_id: str | None = None,
        fencing_token: int | None = None,
        attempt: int | None = None,
        detail: Any = None,
    ) -> None:
        if not self.log_events:
            return
        conn.execute(
            "INSERT INTO events(ts, task_id, worker_id, event, fencing_token, attempt, detail)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                now,
                task_id,
                worker_id,
                event,
                fencing_token,
                attempt,
                None if detail is None else _json(detail),
            ),
        )

    # ------------------------------------------------------------------ helpers

    def _clear_task_data(self, conn: sqlite3.Connection, task_id: str) -> None:
        """Drop handler data once a task reaches a terminal outcome (or is reset).

        Checkpoints, approval records and uncertain-effect markers are the only
        places user payload-like data is kept beyond the task row itself; not
        retaining them for finished tasks is both hygiene and the privacy rule
        documented in ``docs/INTEGRATION.md``.
        """
        conn.execute("DELETE FROM checkpoints WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM approvals WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM uncertain_effects WHERE task_id = ?", (task_id,))

    def _unresolved_effects(self, conn: sqlite3.Connection, task_id: str) -> list[str]:
        return [
            row["effect"]
            for row in conn.execute(
                "SELECT effect FROM uncertain_effects WHERE task_id = ? ORDER BY effect",
                (task_id,),
            )
        ]

    def _park_unknown(
        self,
        conn: sqlite3.Connection,
        now: int,
        task_id: str,
        fencing_token: int,
        error: str,
        *,
        worker_id: str | None = None,
        effects: Sequence[str] | None = None,
        reason: str | None = None,
        reclaims: int | None = None,
    ) -> bool:
        """Move a running task to ``unknown`` without scheduling a retry.

        ``error`` (which may contain handler text) is stored only on the task
        row. The event detail is deliberately limited to structural metadata:
        a fixed reason code, effect names and counters. Handler error messages,
        ``UncertainOutcome.details`` and operator reasons never reach events.
        """
        cur = conn.execute(
            "UPDATE tasks SET state = 'unknown', error = ?, updated_at = ?, owner = NULL,"
            " lease_expires_at = NULL, fencing_token = NULL, next_run_at = 0,"
            " reclaims = COALESCE(?, reclaims)"
            " WHERE id = ? AND state = 'running' AND fencing_token = ?",
            (error, now, reclaims, task_id, fencing_token),
        )
        if cur.rowcount == 0:
            return False
        if effects is None:
            effects = self._unresolved_effects(conn, task_id)
        payload: dict[str, Any] = {}
        if reason is not None:
            payload["reason"] = reason
        if effects:
            payload["effects"] = list(effects)
        if reclaims is not None:
            payload["reclaims"] = reclaims
        self._event(
            conn, now, "outcome_unknown", task_id, worker_id, fencing_token, None,
            payload or None,
        )
        return True

    # ------------------------------------------------------------------ writes

    def add_task(self, spec: TaskSpec) -> bool:
        """Insert one task. Returns ``False`` when an identical task already exists."""
        return self.add_tasks([spec]) > 0

    def add_tasks(self, specs: Sequence[TaskSpec]) -> int:
        """Insert a batch atomically-per-chunk. Returns the number of new tasks.

        Re-submitting an existing task id is a no-op when the specification is
        identical (this is what makes duplicate client requests safe) and raises
        :class:`DuplicateTask` when it differs.
        """
        specs = list(specs)
        if not specs:
            return 0
        self._validate_batch(specs)
        inserted = 0
        for chunk in _chunks(specs, 400):
            inserted += self._insert_chunk(chunk)
        return inserted

    def _validate_batch(self, specs: Sequence[TaskSpec]) -> None:
        seen: set[str] = set()
        keys: dict[str, str] = {}
        for spec in specs:
            if spec.id in seen:
                raise DuplicateTask(f"task id {spec.id!r} appears twice in the batch")
            seen.add(spec.id)
            key = spec.resolved_idempotency_key
            if key in keys:
                raise DuplicateTask(
                    f"idempotency key {key!r} is claimed by both {keys[key]!r} and {spec.id!r}"
                )
            keys[key] = spec.id
            if spec.id in spec.deps:
                raise CycleDetected([spec.id, spec.id])

        dep_ids = {dep for spec in specs for dep in spec.deps}
        unknown = dep_ids - seen
        if unknown:
            known = self._states_of(sorted(unknown))
            missing = sorted(unknown - set(known))
            if missing:
                raise InvalidTask(f"unknown dependencies: {', '.join(missing[:10])}")

        batch_edges = [(spec.id, dep) for spec in specs for dep in spec.deps]
        cycle = find_cycle(seen, batch_edges)
        if cycle is not None:
            raise CycleDetected(cycle)

        # A freshly inserted id cannot participate in a cycle with pre-existing
        # edges, because nothing can already depend on an id that does not exist.
        # The global check is therefore only needed when the batch touches ids
        # that are already stored.
        if self._states_of(sorted(seen)):
            all_ids = {row["id"] for row in self.db.query("SELECT id FROM tasks")} | seen
            all_edges = [
                (row["task_id"], row["depends_on_id"]) for row in self.db.query(
                    "SELECT task_id, depends_on_id FROM task_deps"
                )
            ]
            cycle = find_cycle(all_ids, all_edges + batch_edges)
            if cycle is not None:
                raise CycleDetected(cycle)

    def _states_of(self, ids: Sequence[str]) -> dict[str, str]:
        out: dict[str, str] = {}
        for chunk in _chunks(list(ids), _SQLITE_MAX_VARIABLES):
            marks = ",".join("?" * len(chunk))
            for row in self.db.query(
                f"SELECT id, state FROM tasks WHERE id IN ({marks})", tuple(chunk)
            ):
                out[row["id"]] = row["state"]
        return out

    def _insert_chunk(self, chunk: Sequence[TaskSpec]) -> int:
        now = self.clock.now_ms()
        ids = [spec.id for spec in chunk]
        dep_ids = sorted({dep for spec in chunk for dep in spec.deps})

        def body(conn: sqlite3.Connection) -> int:
            marks = ",".join("?" * len(ids))
            existing = {
                row["id"]: row
                for row in conn.execute(
                    f"SELECT id, type, payload, priority, max_attempts, max_reclaims,"
                    f" lease_ms, timeout_ms, idempotency_key FROM tasks WHERE id IN ({marks})",
                    tuple(ids),
                )
            }
            dep_state: dict[str, str] = {}
            for dep_chunk in _chunks(dep_ids, _SQLITE_MAX_VARIABLES):
                dep_marks = ",".join("?" * len(dep_chunk))
                for row in conn.execute(
                    f"SELECT id, state FROM tasks WHERE id IN ({dep_marks})", tuple(dep_chunk)
                ):
                    dep_state[row["id"]] = row["state"]
            # Dependencies that live in the same chunk are not inserted yet.
            for spec in chunk:
                dep_state.setdefault(spec.id, "pending")

            # A task whose dependency is already dead (failed, cancelled or
            # blocked) can never become runnable. Inserting it as pending would
            # leave it unclaimable forever, so it is born blocked — including
            # when the dead dependency is another task in this same chunk.
            dead_reason: dict[str, str] = {}
            changed = True
            while changed:
                changed = False
                for spec in chunk:
                    if spec.id in existing or spec.id in dead_reason:
                        continue
                    for dep in spec.deps:
                        if dep in dead_reason and dep not in existing:
                            dead_reason[spec.id] = f"dependency {dep!r} blocked"
                            changed = True
                            break
                        dep_st = dep_state.get(dep, "pending")
                        if dep_st in _DEAD_STATES:
                            dead_reason[spec.id] = f"dependency {dep!r} {dep_st}"
                            changed = True
                            break

            inserted = 0
            for spec in chunk:
                row = existing.get(spec.id)
                if row is not None:
                    self._assert_equivalent(conn, spec, row)
                    continue
                key = spec.resolved_idempotency_key
                clash = conn.execute(
                    "SELECT id FROM tasks WHERE idempotency_key = ?", (key,)
                ).fetchone()
                if clash is not None:
                    raise DuplicateTask(
                        f"idempotency key {key!r} is already used by task {clash['id']!r}"
                    )
                pending_deps = sum(
                    1 for dep in spec.deps if dep_state.get(dep, "pending") != "succeeded"
                )
                reason = dead_reason.get(spec.id)
                state = "blocked" if reason is not None else "pending"
                cur = conn.execute(
                    "INSERT INTO tasks (id, type, payload, state, priority, pending_deps,"
                    " max_attempts, max_reclaims, lease_ms, timeout_ms, next_run_at,"
                    " idempotency_key, created_at, updated_at, finished_at, error)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    " ON CONFLICT(id) DO NOTHING",
                    (
                        spec.id,
                        spec.type,
                        _json(spec.payload),
                        state,
                        spec.priority,
                        pending_deps,
                        spec.max_attempts,
                        spec.max_reclaims,
                        spec.lease_ms,
                        spec.timeout_ms,
                        now + max(0, spec.delay_ms),
                        key,
                        now,
                        now,
                        now if reason is not None else None,
                        reason,
                    ),
                )
                if cur.rowcount == 0:  # pragma: no cover - lost a race, treat as existing
                    continue
                inserted += 1
                for dep in spec.deps:
                    conn.execute(
                        "INSERT INTO task_deps(task_id, depends_on_id) VALUES (?, ?)"
                        " ON CONFLICT(task_id, depends_on_id) DO NOTHING",
                        (spec.id, dep),
                    )
                self._event(
                    conn,
                    now,
                    "created",
                    spec.id,
                    None,
                    None,
                    None,
                    {
                        "type": spec.type,
                        "priority": spec.priority,
                        "deps": list(spec.deps),
                        "pending_deps": pending_deps,
                    },
                )
                if reason is not None:
                    self._event(conn, now, "blocked", spec.id, None, None, None, reason)
            return inserted

        return self.db.write(body)

    def _assert_equivalent(
        self, conn: sqlite3.Connection, spec: TaskSpec, row: sqlite3.Row
    ) -> None:
        deps = tuple(
            r["depends_on_id"]
            for r in conn.execute(
                "SELECT depends_on_id FROM task_deps WHERE task_id = ? ORDER BY depends_on_id",
                (spec.id,),
            )
        )
        same = (
            row["type"] == spec.type
            and json.loads(row["payload"]) == spec.payload
            and row["priority"] == spec.priority
            and row["max_attempts"] == spec.max_attempts
            and row["max_reclaims"] == spec.max_reclaims
            and row["lease_ms"] == spec.lease_ms
            and row["timeout_ms"] == spec.timeout_ms
            and row["idempotency_key"] == spec.resolved_idempotency_key
            and deps == tuple(sorted(spec.deps))
        )
        if not same:
            raise DuplicateTask(
                f"task {spec.id!r} already exists with a different definition"
            )

    def add_dependency(self, task_id: str, depends_on_id: str) -> None:
        """Add one edge between two existing tasks, rejecting cycles."""

        def body(conn: sqlite3.Connection) -> None:
            now = self.clock.now_ms()
            states: dict[str, str] = {}
            for tid in (task_id, depends_on_id):
                row = conn.execute("SELECT state FROM tasks WHERE id = ?", (tid,)).fetchone()
                if row is None:
                    raise TaskNotFound(tid)
                states[tid] = row["state"]
            if task_id == depends_on_id:
                raise CycleDetected([task_id, task_id])
            if states[task_id] != "pending":
                # Adding an edge to a running or finished task would make it
                # depend on a task that is not done, which no scheduler can
                # honour.
                raise InvalidTask(
                    f"cannot add a dependency to task {task_id!r} in state"
                    f" {states[task_id]!r}; only pending tasks can gain dependencies"
                )
            edges = [
                (r["task_id"], r["depends_on_id"])
                for r in conn.execute("SELECT task_id, depends_on_id FROM task_deps")
            ]
            if reachable(edges, task_id, depends_on_id):
                raise CycleDetected([depends_on_id, task_id, depends_on_id])
            conn.execute(
                "INSERT INTO task_deps(task_id, depends_on_id) VALUES (?, ?)"
                " ON CONFLICT(task_id, depends_on_id) DO NOTHING",
                (task_id, depends_on_id),
            )
            self._recompute_pending_deps(conn, [task_id])
            self._event(
                conn,
                now,
                "dependency_added",
                task_id,
                None,
                None,
                None,
                {"depends_on": depends_on_id},
            )
            dep_state = states[depends_on_id]
            if dep_state in _DEAD_STATES:
                self._block_task(
                    conn, now, task_id, f"dependency {depends_on_id!r} {dep_state}"
                )

        self.db.write(body)

    # ------------------------------------------------------------------- claim

    def claim(
        self,
        worker_id: str,
        *,
        limit: int = 1,
        lease_ms: int | None = None,
        types: Sequence[str] | None = None,
        now: int | None = None,
    ) -> list[ClaimedTask]:
        """Atomically take up to ``limit`` runnable tasks and issue their leases.

        The selection orders by *aged* priority so that a low-priority task
        cannot starve behind a constant stream of high-priority arrivals.
        """
        if limit < 1:
            return []
        now = self.clock.now_ms() if now is None else now
        default_lease = int(lease_ms or self.default_lease_ms)
        type_clause = ""
        params: dict[str, Any] = {"now": now, "aging": self.aging_ms, "limit": limit}
        if types:
            type_clause = " AND type IN (" + ",".join(f":t{i}" for i in range(len(types))) + ")"
            for i, t in enumerate(types):
                params[f"t{i}"] = t

        def body(conn: sqlite3.Connection) -> list[ClaimedTask]:
            rows = conn.execute(
                "SELECT tasks.id, tasks.type, tasks.payload, tasks.attempt, tasks.runs,"
                " tasks.priority, tasks.lease_ms, tasks.timeout_ms, tasks.idempotency_key,"
                " c.data AS checkpoint"
                " FROM tasks LEFT JOIN checkpoints c ON c.task_id = tasks.id"
                " WHERE tasks.state = 'pending' AND tasks.pending_deps = 0"
                "   AND tasks.next_run_at <= :now AND tasks.cancel_requested = 0"
                + type_clause.replace("type IN", "tasks.type IN")
                + " ORDER BY (tasks.priority + CAST((:now - tasks.created_at) / :aging AS INTEGER))"
                "   DESC, tasks.created_at ASC, tasks.id ASC"
                " LIMIT :limit",
                params,
            ).fetchall()
            if not rows:
                return []

            conn.execute(
                "UPDATE counters SET value = value + ? WHERE name = 'fencing'", (len(rows),)
            )
            highest = conn.execute(
                "SELECT value FROM counters WHERE name = 'fencing'"
            ).fetchone()[0]
            first_token = highest - len(rows) + 1

            claimed: list[ClaimedTask] = []
            for offset, row in enumerate(rows):
                token = first_token + offset
                task_lease = int(row["lease_ms"] or default_lease)
                expires = now + task_lease
                cur = conn.execute(
                    "UPDATE tasks SET state = 'running', owner = ?, fencing_token = ?,"
                    " lease_expires_at = ?, granted_lease_ms = ?, runs = runs + 1,"
                    " started_at = ?, updated_at = ?, next_run_at = 0"
                    " WHERE id = ? AND state = 'pending' AND pending_deps = 0"
                    "   AND cancel_requested = 0",
                    (
                        worker_id,
                        token,
                        expires,
                        task_lease,
                        now,
                        now,
                        row["id"],
                    ),
                )
                if cur.rowcount != 1:  # pragma: no cover - defensive
                    continue
                claimed.append(
                    ClaimedTask(
                        id=row["id"],
                        type=row["type"],
                        payload=json.loads(row["payload"]) if row["payload"] else {},
                        attempt=row["attempt"],
                        runs=row["runs"] + 1,
                        fencing_token=token,
                        lease_ms=task_lease,
                        lease_expires_at=expires,
                        idempotency_key=row["idempotency_key"],
                        priority=row["priority"],
                        timeout_ms=row["timeout_ms"],
                        checkpoint=json.loads(row["checkpoint"]) if row["checkpoint"] else {},
                    )
                )
                self._event(
                    conn,
                    now,
                    "claimed",
                    row["id"],
                    worker_id,
                    token,
                    row["attempt"],
                    {"lease_ms": task_lease, "expires_at": expires},
                )
            return claimed

        return self.db.write(body)

    # --------------------------------------------------------------- heartbeat

    def heartbeat(
        self, worker_id: str, leases: Sequence[tuple[str, int]]
    ) -> HeartbeatResult:
        """Extend the leases we still own.

        ``leases`` is a sequence of ``(task_id, fencing_token)``. A lease that no
        longer matches is reported in :attr:`HeartbeatResult.lost`; a lease whose
        task was flagged for cancellation is reported in
        :attr:`HeartbeatResult.cancelled` and is deliberately *not* extended so
        that a worker that ignores the flag still loses it on schedule.
        """
        result = HeartbeatResult()
        if not leases:
            return result
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> HeartbeatResult:
            for task_id, token in leases:
                cur = conn.execute(
                    "UPDATE tasks SET lease_expires_at = :now"
                    " + COALESCE(granted_lease_ms, lease_ms, :default), updated_at = :now"
                    " WHERE id = :id AND fencing_token = :token AND state = 'running'"
                    "   AND owner = :owner AND cancel_requested = 0",
                    {
                        "now": now,
                        "default": self.default_lease_ms,
                        "id": task_id,
                        "token": token,
                        "owner": worker_id,
                    },
                )
                if cur.rowcount == 1:
                    result.renewed.add(task_id)
                    continue
                row = conn.execute(
                    "SELECT state, fencing_token, cancel_requested FROM tasks WHERE id = ?",
                    (task_id,),
                ).fetchone()
                if row is None:
                    result.lost.add(task_id)
                    self._event(conn, now, "lease_lost", task_id, worker_id, token, None, "missing")
                elif row["state"] == "running" and row["fencing_token"] == token:
                    if row["cancel_requested"]:
                        result.cancelled.add(task_id)
                        self._event(
                            conn, now, "cancel_observed", task_id, worker_id, token, None, None
                        )
                    else:  # pragma: no cover - owner mismatch only
                        result.lost.add(task_id)
                        self._event(
                            conn, now, "lease_lost", task_id, worker_id, token, None, "owner"
                        )
                else:
                    result.lost.add(task_id)
                    self._event(conn, now, "lease_lost", task_id, worker_id, token, None, "fenced")
            return result

        return self.db.write(body)

    # -------------------------------------------------------------- completion

    def complete(
        self,
        task_id: str,
        fencing_token: int,
        result: Any = None,
        *,
        worker_id: str | None = None,
    ) -> bool:
        """Mark a task succeeded. Returns ``False`` when the write was fenced out."""
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> bool:
            row = conn.execute(
                "SELECT state, fencing_token, cancel_requested FROM tasks WHERE id = ?",
                (task_id,),
            ).fetchone()
            if row is None or row["state"] != "running" or row["fencing_token"] != fencing_token:
                self._event(
                    conn,
                    now,
                    "completion_fenced_out",
                    task_id,
                    worker_id,
                    fencing_token,
                    None,
                    None,
                )
                return False
            if row["cancel_requested"]:
                # Cancellation was requested while the handler was running. A
                # late result must not resurrect the task, otherwise "cancel"
                # would silently fail.
                cur = conn.execute(
                    "UPDATE tasks SET state = 'cancelled', error = 'cancelled',"
                    " finished_at = ?, updated_at = ?, owner = NULL,"
                    " lease_expires_at = NULL, fencing_token = NULL, result = NULL"
                    " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                    (now, now, task_id, fencing_token),
                )
                if cur.rowcount == 0:  # pragma: no cover - defensive
                    return False
                self._event(
                    conn, now, "cancelled", task_id, worker_id, fencing_token, None,
                    {"reason": "cancelled after the handler returned"},
                )
                self._clear_task_data(conn, task_id)
                self._block_dependents(conn, now, task_id, f"dependency {task_id!r} cancelled")
                return False
            cur = conn.execute(
                "UPDATE tasks SET state = 'succeeded', result = ?, finished_at = ?,"
                " updated_at = ?, owner = NULL, lease_expires_at = NULL,"
                " fencing_token = NULL, error = NULL"
                " WHERE id = ? AND state = 'running' AND fencing_token = ?"
                "   AND cancel_requested = 0",
                (_json(result), now, now, task_id, fencing_token),
            )
            if cur.rowcount == 0:  # pragma: no cover - cancelled between read and write
                self._event(
                    conn,
                    now,
                    "completion_fenced_out",
                    task_id,
                    worker_id,
                    fencing_token,
                    None,
                    None,
                )
                return False
            self._event(conn, now, "succeeded", task_id, worker_id, fencing_token, None, None)
            self._clear_task_data(conn, task_id)
            self._unblock_dependents(conn, now, task_id)
            return True

        return self.db.write(body)

    def _unblock_dependents(self, conn: sqlite3.Connection, now: int, task_id: str) -> None:
        conn.execute(
            "UPDATE tasks SET pending_deps = pending_deps - 1, updated_at = ?"
            " WHERE state = 'pending' AND pending_deps > 0"
            "   AND id IN (SELECT task_id FROM task_deps WHERE depends_on_id = ?)",
            (now, task_id),
        )

    def fail(
        self,
        task_id: str,
        fencing_token: int,
        error: str,
        *,
        permanent: bool = False,
        worker_id: str | None = None,
    ) -> bool:
        """Record a handler failure, scheduling a retry or failing the task.

        Returns ``False`` when the write was fenced out.
        """
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> bool:
            row = conn.execute(
                "SELECT state, fencing_token, attempt, max_attempts, cancel_requested"
                " FROM tasks WHERE id = ?",
                (task_id,),
            ).fetchone()
            if row is None or row["state"] != "running" or row["fencing_token"] != fencing_token:
                self._event(
                    conn,
                    now,
                    "failure_fenced_out",
                    task_id,
                    worker_id,
                    fencing_token,
                    None,
                    None,
                )
                return False
            if row["cancel_requested"]:
                # A cancelled task must never go back into the queue: claim()
                # skips cancel_requested rows, so a retry would be stuck
                # forever. Honour the cancellation instead.
                cur = conn.execute(
                    "UPDATE tasks SET state = 'cancelled', error = 'cancelled',"
                    " finished_at = ?, updated_at = ?, owner = NULL,"
                    " lease_expires_at = NULL, fencing_token = NULL"
                    " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                    (now, now, task_id, fencing_token),
                )
                if cur.rowcount == 0:  # pragma: no cover - defensive
                    return False
                self._event(
                    conn, now, "cancelled", task_id, worker_id, fencing_token, None,
                    {"reason": "cancelled while failing"},
                )
                self._clear_task_data(conn, task_id)
                self._block_dependents(conn, now, task_id, f"dependency {task_id!r} cancelled")
                return True
            effects = self._unresolved_effects(conn, task_id)
            if not permanent and effects:
                # The handler failed while a non-idempotent external action was
                # still marked as in flight. Retrying blindly could repeat it,
                # so the task is parked for reconciliation instead.
                message = f"{error} (external effect outcome unknown: {', '.join(effects)})"
                self._park_unknown(
                    conn,
                    now,
                    task_id,
                    fencing_token,
                    message,
                    worker_id=worker_id,
                    effects=effects,
                    reason="handler_failed",
                )
                return True
            attempt = row["attempt"] + 1
            if permanent or attempt >= row["max_attempts"]:
                cur = conn.execute(
                    "UPDATE tasks SET state = 'failed', attempt = ?, error = ?,"
                    " finished_at = ?, updated_at = ?, owner = NULL,"
                    " lease_expires_at = NULL, fencing_token = NULL"
                    " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                    (attempt, error, now, now, task_id, fencing_token),
                )
                if cur.rowcount == 0:  # pragma: no cover - defensive
                    return False
                self._event(
                    conn,
                    now,
                    "failed",
                    task_id,
                    worker_id,
                    fencing_token,
                    attempt,
                    {"permanent": permanent},
                )
                self._clear_task_data(conn, task_id)
                self._block_dependents(conn, now, task_id, f"dependency {task_id!r} failed")
                return True

            delay = self.retry_policy.delay_ms(attempt, self._rng)
            cur = conn.execute(
                "UPDATE tasks SET state = 'pending', attempt = ?, error = ?,"
                " next_run_at = ?, updated_at = ?, owner = NULL,"
                " lease_expires_at = NULL, fencing_token = NULL"
                " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                (attempt, error, now + delay, now, task_id, fencing_token),
            )
            if cur.rowcount == 0:  # pragma: no cover - defensive
                return False
            self._event(
                conn,
                now,
                "retry_scheduled",
                task_id,
                worker_id,
                fencing_token,
                attempt,
                {"delay_ms": delay},
            )
            return True

        return self.db.write(body)

    def cancel_running(
        self, task_id: str, fencing_token: int, *, worker_id: str | None = None
    ) -> bool:
        """Worker-side acknowledgement of a cancellation request it observed."""
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> bool:
            cur = conn.execute(
                "UPDATE tasks SET state = 'cancelled', error = 'cancelled',"
                " finished_at = ?, updated_at = ?, owner = NULL,"
                " lease_expires_at = NULL, fencing_token = NULL"
                " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                (now, now, task_id, fencing_token),
            )
            if cur.rowcount == 0:
                self._event(
                    conn, now, "cancel_fenced_out", task_id, worker_id, fencing_token, None, None
                )
                return False
            self._event(conn, now, "cancelled", task_id, worker_id, fencing_token, None, None)
            self._clear_task_data(conn, task_id)
            self._block_dependents(conn, now, task_id, f"dependency {task_id!r} cancelled")
            return True

        return self.db.write(body)

    def release(self, worker_id: str, leases: Sequence[tuple[str, int]]) -> int:
        """Give leases back without consuming a retry attempt (graceful shutdown).

        A task that was asked to be cancelled is *not* put back into the queue:
        ``claim()`` skips cancel-flagged rows, so releasing it would leave a
        task nobody can ever pick up. It is cancelled instead.
        """
        if not leases:
            return 0
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> int:
            released = 0
            for task_id, token in leases:
                row = conn.execute(
                    "SELECT cancel_requested FROM tasks"
                    " WHERE id = ? AND state = 'running' AND owner = ? AND fencing_token = ?",
                    (task_id, worker_id, token),
                ).fetchone()
                if row is None:
                    continue
                if row["cancel_requested"]:
                    cur = conn.execute(
                        "UPDATE tasks SET state = 'cancelled', error = 'cancelled',"
                        " finished_at = ?, updated_at = ?, owner = NULL,"
                        " lease_expires_at = NULL, fencing_token = NULL"
                        " WHERE id = ? AND fencing_token = ? AND state = 'running'"
                        "   AND owner = ? AND cancel_requested = 1",
                        (now, now, task_id, token, worker_id),
                    )
                    if cur.rowcount == 1:
                        self._event(
                            conn, now, "cancelled", task_id, worker_id, token, None,
                            {"reason": "cancelled during shutdown"},
                        )
                        self._clear_task_data(conn, task_id)
                        self._block_dependents(
                            conn, now, task_id, f"dependency {task_id!r} cancelled"
                        )
                    continue
                effects = self._unresolved_effects(conn, task_id)
                if effects:
                    # The worker was shut down while a non-idempotent action
                    # was in flight. Returning the task to pending would let the
                    # next worker repeat it blindly.
                    self._park_unknown(
                        conn,
                        now,
                        task_id,
                        token,
                        "worker stopped while external effect outcome was unknown: "
                        + ", ".join(effects),
                        worker_id=worker_id,
                        effects=effects,
                        reason="released",
                    )
                    continue
                cur = conn.execute(
                    "UPDATE tasks SET state = 'pending', owner = NULL, fencing_token = NULL,"
                    " lease_expires_at = NULL, next_run_at = ?, updated_at = ?"
                    " WHERE id = ? AND fencing_token = ? AND state = 'running' AND owner = ?"
                    "   AND cancel_requested = 0",
                    (now, now, task_id, token, worker_id),
                )
                if cur.rowcount == 1:
                    released += 1
                    self._event(
                        conn, now, "released", task_id, worker_id, token, None, None
                    )
            return released

        return self.db.write(body)

    # ---------------------------------------------------------------- recovery

    def reclaim_expired(self, *, limit: int = 256, now: int | None = None) -> int:
        """Return tasks whose lease expired to the runnable pool.

        This is the recovery path for hard process kills. It is deliberately
        separate from the retry budget: an infrastructure crash must not consume
        the task's own ``max_attempts``, otherwise a single chaos run would fail
        perfectly healthy tasks. It is instead bounded by ``max_reclaims``.
        """
        now = self.clock.now_ms() if now is None else now
        # Cheap read first: the write lock is a shared resource across every
        # worker process, so a reaper that finds nothing must not take it.
        if (
            self.db.query_one(
                "SELECT 1 FROM tasks WHERE state = 'running' AND lease_expires_at < ? LIMIT 1",
                (now,),
            )
            is None
        ):
            return 0

        def body(conn: sqlite3.Connection) -> int:
            rows = conn.execute(
                "SELECT id, fencing_token, reclaims, max_reclaims, cancel_requested, attempt"
                " FROM tasks WHERE state = 'running' AND lease_expires_at < ?"
                " ORDER BY lease_expires_at ASC LIMIT ?",
                (now, limit),
            ).fetchall()
            reclaimed = 0
            for row in rows:
                task_id = row["id"]
                token = row["fencing_token"]
                if row["cancel_requested"]:
                    cur = conn.execute(
                        "UPDATE tasks SET state = 'cancelled', error = 'cancelled',"
                        " finished_at = ?, updated_at = ?, owner = NULL,"
                        " lease_expires_at = NULL, fencing_token = NULL"
                        " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                        (now, now, task_id, token),
                    )
                    if cur.rowcount == 1:
                        reclaimed += 1
                        self._event(
                            conn, now, "cancelled", task_id, None, token, None, "on reclaim"
                        )
                        self._clear_task_data(conn, task_id)
                        self._block_dependents(
                            conn, now, task_id, f"dependency {task_id!r} cancelled"
                        )
                    continue
                effects = self._unresolved_effects(conn, task_id)
                if effects:
                    # The owner died while a non-idempotent action was marked in
                    # flight. The action may or may not have happened: park the
                    # task for reconciliation instead of retrying it.
                    if self._park_unknown(
                        conn,
                        now,
                        task_id,
                        token,
                        "lease expired while external effect outcome was unknown: "
                        + ", ".join(effects),
                        effects=effects,
                        reason="lease_expired",
                        reclaims=row["reclaims"] + 1,
                    ):
                        reclaimed += 1
                    continue
                if row["reclaims"] + 1 > row["max_reclaims"]:
                    cur = conn.execute(
                        "UPDATE tasks SET state = 'failed', reclaims = reclaims + 1,"
                        " error = 'lease expired too many times', finished_at = ?,"
                        " updated_at = ?, owner = NULL, lease_expires_at = NULL,"
                        " fencing_token = NULL"
                        " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                        (now, now, task_id, token),
                    )
                    if cur.rowcount == 1:
                        reclaimed += 1
                        self._event(
                            conn,
                            now,
                            "failed",
                            task_id,
                            None,
                            token,
                            row["attempt"],
                            {"permanent": True, "reason": "max_reclaims"},
                        )
                        self._clear_task_data(conn, task_id)
                        self._block_dependents(
                            conn, now, task_id, f"dependency {task_id!r} failed"
                        )
                    continue
                cur = conn.execute(
                    "UPDATE tasks SET state = 'pending', reclaims = reclaims + 1,"
                    " owner = NULL, fencing_token = NULL, lease_expires_at = NULL,"
                    " next_run_at = ?, updated_at = ?"
                    " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                    (now, now, task_id, token),
                )
                if cur.rowcount == 1:
                    reclaimed += 1
                    self._event(
                        conn,
                        now,
                        "lease_expired_reclaimed",
                        task_id,
                        None,
                        token,
                        row["attempt"],
                        {"reclaims": row["reclaims"] + 1},
                    )
            return reclaimed

        return self.db.write(body)

    # ------------------------------------- handler state, approvals, uncertainty

    def save_checkpoint(
        self,
        task_id: str,
        fencing_token: int,
        state: Any,
        *,
        worker_id: str | None = None,
    ) -> bool:
        """Persist intermediate handler state for the current lease.

        Fenced by ``fencing_token`` and only allowed while the task is running,
        so a worker that lost its lease cannot overwrite the state of the worker
        that replaced it. The payload is stored verbatim and is never written to
        the event log.
        """
        now = self.clock.now_ms()
        data = _json(state)

        def body(conn: sqlite3.Connection) -> bool:
            cur = conn.execute(
                "UPDATE tasks SET updated_at = ?"
                " WHERE id = ? AND state = 'running' AND fencing_token = ?",
                (now, task_id, fencing_token),
            )
            if cur.rowcount == 0:
                self._event(
                    conn,
                    now,
                    "checkpoint_fenced_out",
                    task_id,
                    worker_id,
                    fencing_token,
                    None,
                    None,
                )
                return False
            conn.execute(
                "INSERT INTO checkpoints(task_id, data, updated_at, fencing_token)"
                " VALUES (?, ?, ?, ?)"
                " ON CONFLICT(task_id) DO UPDATE SET data = excluded.data,"
                " updated_at = excluded.updated_at, fencing_token = excluded.fencing_token",
                (task_id, data, now, fencing_token),
            )
            return True

        return self.db.write(body)

    def load_checkpoint(self, task_id: str) -> dict:
        """Return the stored checkpoint for a task, or ``{}`` when there is none."""
        row = self.db.query_one("SELECT data FROM checkpoints WHERE task_id = ?", (task_id,))
        if row is None:
            return {}
        return json.loads(row["data"])

    def has_checkpoint(self, task_id: str) -> bool:
        """True when a checkpoint row exists, including one holding ``{}``."""
        return (
            self.db.query_one(
                "SELECT 1 FROM checkpoints WHERE task_id = ?", (task_id,)
            )
            is not None
        )

    def begin_uncertain_effect(
        self,
        task_id: str,
        fencing_token: int,
        effect: str,
        *,
        details: dict | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Record that a non-idempotent external action is about to be attempted.

        Until the matching :meth:`end_uncertain_effect` lands, any loss of this
        lease (crash, timeout, shutdown, heartbeat loss) parks the task in
        ``unknown`` instead of retrying it: the action may already have had an
        external effect that CrashFlow cannot undo or detect on its own.
        """
        now = self.clock.now_ms()
        if not isinstance(effect, str) or not effect.strip():
            raise ValueError("effect name must be non-empty")

        def body(conn: sqlite3.Connection) -> bool:
            row = conn.execute(
                "SELECT 1 FROM tasks WHERE id = ? AND state = 'running'"
                " AND fencing_token = ?",
                (task_id, fencing_token),
            ).fetchone()
            if row is None:
                self._event(
                    conn,
                    now,
                    "uncertain_effect_fenced_out",
                    task_id,
                    worker_id,
                    fencing_token,
                    None,
                    {"effect": effect, "phase": "begin"},
                )
                return False
            conn.execute(
                "INSERT INTO uncertain_effects(task_id, effect, details, started_at,"
                " fencing_token) VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT(task_id, effect) DO UPDATE SET details = excluded.details,"
                " started_at = excluded.started_at, fencing_token = excluded.fencing_token",
                (task_id, effect, _json(details or {}), now, fencing_token),
            )
            self._event(
                conn,
                now,
                "uncertain_effect_begin",
                task_id,
                worker_id,
                fencing_token,
                None,
                {"effect": effect},
            )
            return True

        return self.db.write(body)

    def end_uncertain_effect(
        self,
        task_id: str,
        fencing_token: int,
        effect: str,
        *,
        checkpoint: Any = _UNSET,
        worker_id: str | None = None,
    ) -> bool:
        """Clear the in-flight marker once the external outcome is known.

        When ``checkpoint`` is supplied, closing the marker and persisting the
        confirmed intermediate state happen in the *same* transaction. That
        removes the crash window between "the external action succeeded, the
        marker is closed" and "the checkpoint says so": a crash either leaves
        the marker open (task parks ``unknown``) or leaves the confirmed
        checkpoint in place (the next attempt verifies instead of repeating the
        action).
        """
        now = self.clock.now_ms()
        if not isinstance(effect, str) or not effect.strip():
            raise ValueError("effect name must be non-empty")

        def body(conn: sqlite3.Connection) -> bool:
            row = conn.execute(
                "SELECT 1 FROM tasks WHERE id = ? AND state = 'running'"
                " AND fencing_token = ?",
                (task_id, fencing_token),
            ).fetchone()
            if row is None:
                self._event(
                    conn,
                    now,
                    "uncertain_effect_fenced_out",
                    task_id,
                    worker_id,
                    fencing_token,
                    None,
                    {"effect": effect, "phase": "end"},
                )
                return False
            cur = conn.execute(
                "DELETE FROM uncertain_effects WHERE task_id = ? AND effect = ?",
                (task_id, effect),
            )
            if cur.rowcount == 0:
                raise ValueError(
                    f"no open uncertain effect {effect!r} for task {task_id!r}"
                )
            if checkpoint is not _UNSET:
                data = _json(checkpoint)
                conn.execute(
                    "UPDATE tasks SET updated_at = ? WHERE id = ?",
                    (now, task_id),
                )
                conn.execute(
                    "INSERT INTO checkpoints(task_id, data, updated_at, fencing_token)"
                    " VALUES (?, ?, ?, ?)"
                    " ON CONFLICT(task_id) DO UPDATE SET data = excluded.data,"
                    " updated_at = excluded.updated_at,"
                    " fencing_token = excluded.fencing_token",
                    (task_id, data, now, fencing_token),
                )
            self._event(
                conn,
                now,
                "uncertain_effect_end",
                task_id,
                worker_id,
                fencing_token,
                None,
                {"effect": effect},
            )
            return True

        return self.db.write(body)

    def uncertain_effects(self, task_id: str) -> list[dict]:
        """List the external effects whose outcome is still unresolved."""
        return [
            {
                "effect": row["effect"],
                "details": json.loads(row["details"]) if row["details"] else {},
                "started_at": row["started_at"],
                "fencing_token": row["fencing_token"],
            }
            for row in self.db.query(
                "SELECT effect, details, started_at, fencing_token FROM uncertain_effects"
                " WHERE task_id = ? ORDER BY effect",
                (task_id,),
            )
        ]

    def approval_decision(
        self,
        task_id: str,
        action: str,
        *,
        details: dict | None = None,
        fencing_token: int | None = None,
    ) -> str | None:
        """Return the decision for ``(task_id, action)`` bound to exact content.

        Omitted ``details`` means the empty object, exactly like ``{}``, and is
        compared against the canonical approval content. An approval granted
        for one payload/destination can therefore never authorise a different
        one (or a request that omits details) under the same action name.

        When ``fencing_token`` is supplied, a decision is only returned while
        the task is still running under that exact token; a stale worker sees
        no decision and must go through the fenced ``request_approval`` path
        (which stops it with ``LeaseLost``) instead of resuming on an old
        approval.
        """
        if fencing_token is None:
            row = self.db.query_one(
                "SELECT decision, details FROM approvals WHERE task_id = ? AND action = ?",
                (task_id, action),
            )
        else:
            row = self.db.query_one(
                "SELECT a.decision, a.details FROM approvals a"
                " JOIN tasks t ON t.id = a.task_id"
                " WHERE a.task_id = ? AND a.action = ?"
                " AND t.state = 'running' AND t.fencing_token = ?",
                (task_id, action, fencing_token),
            )
        if row is None:
            return None
        if row["details"] != _json(details or {}):
            return None
        return row["decision"]

    def request_approval(
        self,
        task_id: str,
        fencing_token: int,
        action: str,
        *,
        details: dict | None = None,
        requested_by: str | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Park a running task in ``awaiting_approval`` until a human decides.

        The lease is released at the same time, so the worker slot is free while
        the task waits. Resuming creates a brand-new lease and fencing token.
        """
        now = self.clock.now_ms()
        if not action:
            raise ValueError("approval action must be non-empty")
        encoded = _json(details or {})

        def body(conn: sqlite3.Connection) -> bool:
            row = conn.execute(
                "SELECT state, fencing_token, attempt, cancel_requested FROM tasks WHERE id = ?",
                (task_id,),
            ).fetchone()
            if row is None or row["state"] != "running" or row["fencing_token"] != fencing_token:
                self._event(
                    conn,
                    now,
                    "approval_fenced_out",
                    task_id,
                    worker_id,
                    fencing_token,
                    None,
                    {"action": action},
                )
                return False
            if row["cancel_requested"]:
                cur = conn.execute(
                    "UPDATE tasks SET state = 'cancelled', error = 'cancelled',"
                    " finished_at = ?, updated_at = ?, owner = NULL,"
                    " lease_expires_at = NULL, fencing_token = NULL"
                    " WHERE id = ? AND state = 'running' AND fencing_token = ?"
                    "   AND cancel_requested = 1",
                    (now, now, task_id, fencing_token),
                )
                if cur.rowcount == 1:
                    self._event(
                        conn,
                        now,
                        "cancelled",
                        task_id,
                        worker_id,
                        fencing_token,
                        None,
                        {"reason": "cancel_requested_before_approval"},
                    )
                    self._clear_task_data(conn, task_id)
                    self._block_dependents(
                        conn, now, task_id, f"dependency {task_id!r} cancelled"
                    )
                return False
            cur = conn.execute(
                "UPDATE tasks SET state = 'awaiting_approval', updated_at = ?, owner = NULL,"
                " lease_expires_at = NULL, fencing_token = NULL, next_run_at = 0"
                " WHERE id = ? AND state = 'running' AND fencing_token = ?"
                "   AND cancel_requested = 0",
                (now, task_id, fencing_token),
            )
            if cur.rowcount == 0:  # pragma: no cover - defensive
                return False
            existing = conn.execute(
                "SELECT decision, details FROM approvals WHERE task_id = ? AND action = ?",
                (task_id, action),
            ).fetchone()
            if existing is None:
                conn.execute(
                    "INSERT INTO approvals(task_id, action, details, decision, requested_at,"
                    " requested_by) VALUES (?, ?, ?, 'pending', ?, ?)",
                    (task_id, action, encoded, now, requested_by),
                )
            elif existing["decision"] == "pending":
                conn.execute(
                    "UPDATE approvals SET details = ?, requested_at = ?, requested_by = ?"
                    " WHERE task_id = ? AND action = ? AND decision = 'pending'",
                    (encoded, now, requested_by, task_id, action),
                )
            else:
                # A previous decision must never authorise a new request without
                # fresh human review, even if the details happen to match (the
                # context only asks when no matching decision applies).
                conn.execute(
                    "UPDATE approvals SET details = ?, decision = 'pending', reason = NULL,"
                    " decided_at = NULL, requested_at = ?, requested_by = ?"
                    " WHERE task_id = ? AND action = ?",
                    (encoded, now, requested_by, task_id, action),
                )
            self._event(
                conn,
                now,
                "approval_requested",
                task_id,
                worker_id,
                fencing_token,
                row["attempt"],
                {"action": action},
            )
            return True

        return self.db.write(body)

    def approvals(self, task_id: str) -> list[dict]:
        return [
            {
                "task_id": row["task_id"],
                "action": row["action"],
                "details": json.loads(row["details"]) if row["details"] else {},
                "decision": row["decision"],
                "reason": row["reason"],
                "requested_at": row["requested_at"],
                "requested_by": row["requested_by"],
                "decided_at": row["decided_at"],
            }
            for row in self.db.query(
                "SELECT * FROM approvals WHERE task_id = ? ORDER BY action", (task_id,)
            )
        ]

    def approve(self, task_id: str, action: str, *, reason: str | None = None) -> bool:
        """Approve a pending request and make the task runnable again."""
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> bool:
            task_row = conn.execute(
                "SELECT state FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
            if task_row is None:
                raise TaskNotFound(task_id)
            if task_row["state"] != "awaiting_approval":
                return False
            approval_row = conn.execute(
                "SELECT decision FROM approvals WHERE task_id = ? AND action = ?",
                (task_id, action),
            ).fetchone()
            if approval_row is None or approval_row["decision"] != "pending":
                return False
            cur = conn.execute(
                "UPDATE approvals SET decision = 'approved', reason = ?, decided_at = ?"
                " WHERE task_id = ? AND action = ? AND decision = 'pending'",
                (reason, now, task_id, action),
            )
            if cur.rowcount != 1:  # pragma: no cover - defensive under write lock
                raise CorruptState(
                    f"approval {action!r} for task {task_id!r} changed during approval"
                )
            updated = conn.execute(
                "UPDATE tasks SET state = 'pending', error = NULL, cancel_requested = 0,"
                " next_run_at = ?, updated_at = ?"
                " WHERE id = ? AND state = 'awaiting_approval'",
                (now, now, task_id),
            )
            if updated.rowcount != 1:  # pragma: no cover - defensive under write lock
                raise CorruptState(
                    f"task {task_id!r} left awaiting_approval while approving"
                )
            self._event(
                conn,
                now,
                "approval_granted",
                task_id,
                None,
                None,
                None,
                {"action": action},
            )
            return True

        return self.db.write(body)

    def deny(self, task_id: str, action: str, *, reason: str | None = None) -> bool:
        """Refuse a pending request: the task is cancelled, never retried."""
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> bool:
            task_row = conn.execute(
                "SELECT state FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
            if task_row is None:
                raise TaskNotFound(task_id)
            if task_row["state"] != "awaiting_approval":
                return False
            approval_row = conn.execute(
                "SELECT decision FROM approvals WHERE task_id = ? AND action = ?",
                (task_id, action),
            ).fetchone()
            if approval_row is None or approval_row["decision"] != "pending":
                return False
            cur = conn.execute(
                "UPDATE approvals SET decision = 'denied', reason = ?, decided_at = ?"
                " WHERE task_id = ? AND action = ? AND decision = 'pending'",
                (reason, now, task_id, action),
            )
            if cur.rowcount != 1:  # pragma: no cover - defensive under write lock
                raise CorruptState(
                    f"approval {action!r} for task {task_id!r} changed during denial"
                )
            message = f"approval denied for {action!r}"
            if reason:
                message = f"{message}: {reason}"
            updated = conn.execute(
                "UPDATE tasks SET state = 'cancelled', error = ?, finished_at = ?,"
                " updated_at = ?, cancel_requested = 0"
                " WHERE id = ? AND state = 'awaiting_approval'",
                (message, now, now, task_id),
            )
            if updated.rowcount != 1:  # pragma: no cover - defensive under write lock
                raise CorruptState(
                    f"task {task_id!r} left awaiting_approval while denying"
                )
            self._event(
                conn,
                now,
                "approval_denied",
                task_id,
                None,
                None,
                None,
                {"action": action},
            )
            self._clear_task_data(conn, task_id)
            self._block_dependents(conn, now, task_id, f"dependency {task_id!r} cancelled")
            return True

        return self.db.write(body)

    def mark_unknown(
        self,
        task_id: str,
        fencing_token: int,
        reason: str,
        *,
        worker_id: str | None = None,
        code: str | None = None,
    ) -> bool:
        """Park a running task as ``unknown`` after an unverifiable external action.

        ``reason`` is the human-readable error stored on the task row; ``code``
        is the fixed, non-sensitive reason recorded in the event log.
        """
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> bool:
            row = conn.execute(
                "SELECT state, fencing_token, cancel_requested FROM tasks WHERE id = ?",
                (task_id,),
            ).fetchone()
            if row is None or row["state"] != "running" or row["fencing_token"] != fencing_token:
                return False
            if row["cancel_requested"]:
                cur = conn.execute(
                    "UPDATE tasks SET state = 'cancelled', error = 'cancelled',"
                    " finished_at = ?, updated_at = ?, owner = NULL,"
                    " lease_expires_at = NULL, fencing_token = NULL"
                    " WHERE id = ? AND state = 'running' AND fencing_token = ?"
                    "   AND cancel_requested = 1",
                    (now, now, task_id, fencing_token),
                )
                if cur.rowcount == 1:
                    self._event(
                        conn,
                        now,
                        "cancelled",
                        task_id,
                        worker_id,
                        fencing_token,
                        None,
                        {"reason": "cancel_requested_before_unknown"},
                    )
                    self._clear_task_data(conn, task_id)
                    self._block_dependents(
                        conn, now, task_id, f"dependency {task_id!r} cancelled"
                    )
                return False
            return self._park_unknown(
                conn,
                now,
                task_id,
                fencing_token,
                reason,
                worker_id=worker_id,
                reason=code or "manual",
            )

        return self.db.write(body)

    def resolve_unknown(
        self,
        task_id: str,
        *,
        outcome: str,
        result: Any = None,
        reason: str | None = None,
    ) -> str:
        """Apply a human (or reconciliation job) decision to an ``unknown`` task.

        ``outcome`` is ``succeeded`` (the action did happen; optionally store the
        verified result), ``failed`` (it did not happen and must not be retried)
        or ``retry`` (it is safe to run the task again from its checkpoint).
        """
        if outcome not in {"succeeded", "failed", "retry"}:
            raise ValueError("outcome must be one of succeeded|failed|retry")
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> str:
            row = conn.execute("SELECT state FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                raise TaskNotFound(task_id)
            if row["state"] != "unknown":
                raise InvalidTask(
                    f"task {task_id!r} is in state {row['state']!r}, not 'unknown'"
                )
            detail = {"outcome": outcome}
            if outcome == "succeeded":
                conn.execute(
                    "UPDATE tasks SET state = 'succeeded', result = ?, error = NULL,"
                    " cancel_requested = 0, finished_at = ?, updated_at = ?"
                    " WHERE id = ? AND state = 'unknown'",
                    (_json(result), now, now, task_id),
                )
                self._event(conn, now, "resolved", task_id, None, None, None, detail)
                self._clear_task_data(conn, task_id)
                self._unblock_dependents(conn, now, task_id)
                return "succeeded"
            if outcome == "failed":
                message = reason or "resolved as failed after unknown external outcome"
                conn.execute(
                    "UPDATE tasks SET state = 'failed', error = ?, cancel_requested = 0,"
                    " finished_at = ?, updated_at = ? WHERE id = ? AND state = 'unknown'",
                    (message, now, now, task_id),
                )
                self._event(conn, now, "resolved", task_id, None, None, None, detail)
                self._clear_task_data(conn, task_id)
                self._block_dependents(conn, now, task_id, f"dependency {task_id!r} failed")
                return "failed"
            # retry: the operator confirmed the external action did not happen
            # (or is safe to repeat). Drop the uncertainty markers so the next
            # attempt is allowed to run, but keep the checkpoint and approvals.
            conn.execute("DELETE FROM uncertain_effects WHERE task_id = ?", (task_id,))
            conn.execute(
                "UPDATE tasks SET state = 'pending', error = NULL, cancel_requested = 0,"
                " next_run_at = ?, updated_at = ?"
                " WHERE id = ? AND state = 'unknown'",
                (now, now, task_id),
            )
            self._event(conn, now, "resolved", task_id, None, None, None, detail)
            return "pending"

        return self.db.write(body)

    # ------------------------------------------------------- user-level actions

    def cancel(self, task_id: str, *, cascade: bool = False, reason: str = "cancelled") -> str:
        """Cancel a task (and optionally everything downstream of it).

        A running task is flagged; its worker observes the flag on the next
        heartbeat and stops. A pending, blocked or failed task transitions
        immediately. A succeeded task cannot itself be cancelled, but with
        ``cascade`` its unfinished downstream cone still can be. Dependents that
        already succeeded are never touched.

        Returns the resulting state of ``task_id`` itself:
        ``cancelled``, ``cancel_requested``, ``succeeded`` or the unchanged
        state when there was nothing to do.
        """
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> str:
            row = conn.execute("SELECT state FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                raise TaskNotFound(task_id)
            state = row["state"]

            targets: list[str] = []
            if state != "succeeded":
                targets.append(task_id)
            if cascade:
                targets.extend(sorted(self._transitive_dependents(conn, task_id)))
            if not targets:
                return state

            final_state = state
            for tid in targets:
                cur = conn.execute(
                    "UPDATE tasks SET state = 'cancelled', error = ?, finished_at = ?,"
                    " updated_at = ?, owner = NULL, lease_expires_at = NULL,"
                    " fencing_token = NULL"
                    " WHERE id = ? AND state IN"
                    " ('pending', 'blocked', 'failed', 'unknown', 'awaiting_approval')",
                    (reason, now, now, tid),
                )
                if cur.rowcount == 1:
                    self._event(conn, now, "cancelled", tid, None, None, None, None)
                    self._clear_task_data(conn, tid)
                    self._block_dependents(conn, now, tid, f"dependency {tid!r} cancelled")
                    if tid == task_id:
                        final_state = "cancelled"
                    continue
                flagged = conn.execute(
                    "UPDATE tasks SET cancel_requested = 1, updated_at = ?"
                    " WHERE id = ? AND state = 'running'",
                    (now, tid),
                )
                if flagged.rowcount == 1:
                    self._event(conn, now, "cancel_requested", tid, None, None, None, None)
                    if tid == task_id:
                        final_state = "cancel_requested"
            return final_state

        return self.db.write(body)

    def requeue(
        self, task_id: str, *, reason: str = "requeued", force: bool = False
    ) -> int:
        """Reset a task and everything downstream back to pending.

        Dependents are always reset as well: a task that already consumed a
        result must be re-run when that result is withdrawn.

        Requeue refuses tasks that are not safe to start over blindly:
        ``unknown`` tasks (use :meth:`resolve_unknown`), any target with an
        unresolved uncertain-effect marker, and ``running`` targets unless
        ``force=True`` is passed explicitly. Under ``force`` the old worker is
        fenced out only when it next renews its lease or writes, so an in-flight
        non-idempotent external effect may still land: forcing is unsafe unless
        the effect is idempotent or the operator knows the worker is gone.
        ``reason`` is accepted for API/CLI compatibility but deliberately never
        written to the event log.
        """
        _ = reason
        now = self.clock.now_ms()

        def body(conn: sqlite3.Connection) -> int:
            if conn.execute("SELECT 1 FROM tasks WHERE id = ?", (task_id,)).fetchone() is None:
                raise TaskNotFound(task_id)
            targets = [task_id] + sorted(self._transitive_dependents(conn, task_id))
            for tid in targets:
                row = conn.execute(
                    "SELECT state FROM tasks WHERE id = ?", (tid,)
                ).fetchone()
                state = row["state"] if row is not None else None
                markers = conn.execute(
                    "SELECT COUNT(*) AS n FROM uncertain_effects WHERE task_id = ?",
                    (tid,),
                ).fetchone()["n"]
                if state == "unknown":
                    raise InvalidTask(
                        f"cannot requeue task {tid!r} in state 'unknown';"
                        " resolve it explicitly with resolve_unknown() or cancel it"
                    )
                if markers:
                    raise InvalidTask(
                        f"cannot requeue task {tid!r} with {markers} unresolved"
                        " uncertain-effect marker(s); resolve the unknown outcome or cancel it"
                    )
                if state == "running" and not force:
                    raise InvalidTask(
                        f"cannot requeue running task {tid!r}; pass force=True to reset it"
                        " (unsafe for in-flight non-idempotent effects)"
                    )
            reset = 0
            for tid in targets:
                cur = conn.execute(
                    "UPDATE tasks SET state = 'pending', attempt = 0, reclaims = 0,"
                    " owner = NULL, fencing_token = NULL, lease_expires_at = NULL,"
                    " cancel_requested = 0, next_run_at = ?, updated_at = ?,"
                    " finished_at = NULL, result = NULL, error = NULL"
                    " WHERE id = ?",
                    (now, now, tid),
                )
                if cur.rowcount == 1:
                    reset += 1
                    # A requeue is an explicit operator decision to start over:
                    # old checkpoints, approvals and markers must not leak into
                    # the new run.
                    self._clear_task_data(conn, tid)
                    self._event(conn, now, "requeued", tid, None, None, None, None)
            self._recompute_pending_deps(conn, targets)
            # A requeued task (or dependent) whose dependency is dead can never
            # become runnable; block it (and its cone) rather than leaving it
            # pending forever.
            for tid in targets:
                dead = conn.execute(
                    "SELECT d.depends_on_id, p.state FROM task_deps d"
                    " JOIN tasks p ON p.id = d.depends_on_id"
                    " WHERE d.task_id = ? AND p.state IN ('failed', 'cancelled', 'blocked')"
                    " ORDER BY d.depends_on_id LIMIT 1",
                    (tid,),
                ).fetchone()
                if dead is not None:
                    self._block_task(
                        conn, now, tid, f"dependency {dead['depends_on_id']!r} {dead['state']}"
                    )
            return reset

        return self.db.write(body)

    def _transitive_dependents(self, conn: sqlite3.Connection, root: str) -> set[str]:
        rows = conn.execute(
            "WITH RECURSIVE d(id) AS ("
            "  SELECT task_id FROM task_deps WHERE depends_on_id = :root"
            "  UNION"
            "  SELECT td.task_id FROM task_deps td JOIN d ON td.depends_on_id = d.id"
            ") SELECT id FROM d",
            {"root": root},
        ).fetchall()
        return {r["id"] for r in rows} - {root}

    def _recompute_pending_deps(self, conn: sqlite3.Connection, ids: Iterable[str]) -> None:
        for chunk in _chunks(list(ids), _SQLITE_MAX_VARIABLES):
            marks = ",".join("?" * len(chunk))
            conn.execute(
                f"UPDATE tasks SET pending_deps = ("
                f"  SELECT COUNT(*) FROM task_deps d"
                f"  JOIN tasks p ON p.id = d.depends_on_id"
                f"  WHERE d.task_id = tasks.id AND p.state <> 'succeeded')"
                f" WHERE id IN ({marks})",
                tuple(chunk),
            )

    def _block_task(
        self, conn: sqlite3.Connection, now: int, task_id: str, reason: str
    ) -> bool:
        cur = conn.execute(
            "UPDATE tasks SET state = 'blocked', error = ?, finished_at = ?, updated_at = ?"
            " WHERE id = ? AND state = 'pending'",
            (reason, now, now, task_id),
        )
        if cur.rowcount == 0:
            return False
        self._event(conn, now, "blocked", task_id, None, None, None, reason)
        self._block_dependents(conn, now, task_id, f"dependency {task_id!r} blocked")
        return True

    def _block_dependents(
        self, conn: sqlite3.Connection, now: int, task_id: str, reason: str
    ) -> None:
        rows = conn.execute(
            "WITH RECURSIVE d(id) AS ("
            "  SELECT task_id FROM task_deps WHERE depends_on_id = :root"
            "  UNION"
            "  SELECT td.task_id FROM task_deps td JOIN d ON td.depends_on_id = d.id"
            ") UPDATE tasks SET state = 'blocked', error = :reason, finished_at = :now,"
            "  updated_at = :now"
            "  WHERE state = 'pending' AND id IN (SELECT id FROM d) RETURNING id",
            {"root": task_id, "reason": reason, "now": now},
        ).fetchall()
        for row in rows:
            self._event(conn, now, "blocked", row["id"], None, None, None, reason)

    # ------------------------------------------------------------------ control

    def request_shutdown(self, worker_id: str | None = None, now: int | None = None) -> None:
        ts = self.clock.now_ms() if now is None else now
        if worker_id is None:
            self.db.execute(
                "UPDATE control SET value = ? WHERE key = 'shutdown_requested_at'", (ts,)
            )
        else:
            self.db.execute(
                "INSERT INTO stop_requests(worker_id, ts) VALUES (?, ?)"
                " ON CONFLICT(worker_id) DO UPDATE SET ts = excluded.ts",
                (worker_id, ts),
            )

    def clear_shutdown(self, worker_id: str | None = None) -> None:
        if worker_id is None:
            self.db.execute("UPDATE control SET value = 0 WHERE key = 'shutdown_requested_at'")
        else:
            self.db.execute("DELETE FROM stop_requests WHERE worker_id = ?", (worker_id,))

    def shutdown_requested(self, worker_id: str) -> bool:
        row = self.db.query_one(
            "SELECT value FROM control WHERE key = 'shutdown_requested_at'"
        )
        if row is not None and int(row["value"]) > 0:
            return True
        return (
            self.db.query_one(
                "SELECT 1 FROM stop_requests WHERE worker_id = ?", (worker_id,)
            )
            is not None
        )

    # -------------------------------------------------------------------- reads

    def get_task(self, task_id: str) -> TaskRow:
        row = self.db.query_one("SELECT * FROM tasks WHERE id = ?", (task_id,))
        if row is None:
            raise TaskNotFound(task_id)
        deps = tuple(
            r["depends_on_id"]
            for r in self.db.query(
                "SELECT depends_on_id FROM task_deps WHERE task_id = ? ORDER BY depends_on_id",
                (task_id,),
            )
        )
        return TaskRow.from_row(row, deps)

    def list_tasks(
        self, *, state: str | None = None, limit: int = 200, offset: int = 0
    ) -> list[TaskRow]:
        if state is None:
            rows = self.db.query(
                "SELECT * FROM tasks ORDER BY created_at, id LIMIT ? OFFSET ?", (limit, offset)
            )
        else:
            rows = self.db.query(
                "SELECT * FROM tasks WHERE state = ? ORDER BY created_at, id LIMIT ? OFFSET ?",
                (state, limit, offset),
            )
        return [TaskRow.from_row(r) for r in rows]

    def counts(self) -> dict[str, int]:
        out = {str(s): 0 for s in TaskState}
        for row in self.db.query("SELECT state, COUNT(*) AS n FROM tasks GROUP BY state"):
            out[row["state"]] = row["n"]
        out["total"] = sum(out[str(s)] for s in TaskState)
        return out

    def running(self) -> list[TaskRow]:
        rows = self.db.query("SELECT * FROM tasks WHERE state = 'running' ORDER BY id")
        return [TaskRow.from_row(r) for r in rows]

    def events(
        self,
        *,
        task_id: str | None = None,
        since_seq: int = 0,
        limit: int = 200,
    ) -> list[dict]:
        if task_id is None:
            rows = self.db.query(
                "SELECT * FROM events WHERE seq > ? ORDER BY seq LIMIT ?", (since_seq, limit)
            )
        else:
            rows = self.db.query(
                "SELECT * FROM events WHERE task_id = ? AND seq > ? ORDER BY seq LIMIT ?",
                (task_id, since_seq, limit),
            )
        return [
            {
                "seq": r["seq"],
                "ts": r["ts"],
                "task_id": r["task_id"],
                "worker_id": r["worker_id"],
                "event": r["event"],
                "fencing_token": r["fencing_token"],
                "attempt": r["attempt"],
                "detail": json.loads(r["detail"]) if r["detail"] else None,
            }
            for r in rows
        ]

    def is_idle(self, *, types: Sequence[str] | None = None) -> bool:
        """True when no work can make progress right now, optionally scoped to types.

        Runnable pending tasks and running tasks count as busy. Tasks parked in
        ``awaiting_approval`` or ``unknown`` (and pending tasks waiting on them)
        cannot make progress without an operator decision, so they must not keep
        a worker polling forever. A worker restricted to some types must not wait
        for work it can never claim, otherwise ``--once`` would never terminate.
        """
        sql = (
            "SELECT COUNT(*) AS n FROM tasks"
            " WHERE (state = 'running'"
            "   OR (state = 'pending' AND pending_deps = 0 AND cancel_requested = 0))"
        )
        params: tuple = ()
        if types:
            marks = ",".join("?" * len(types))
            sql += f" AND type IN ({marks})"
            params = tuple(types)
        row = self.db.query_one(sql, params)
        return row["n"] == 0

    def wait_idle(self, timeout_ms: int = 60_000, poll_ms: int = 50) -> bool:
        deadline = time.monotonic() + timeout_ms / 1000.0
        while time.monotonic() < deadline:
            if self.is_idle():
                return True
            time.sleep(poll_ms / 1000.0)
        return self.is_idle()

    # -------------------------------------------------------------- invariants

    def verify(self) -> list[dict]:
        """Return a list of invariant violations; empty means the store is sane."""
        problems: list[dict] = []

        def add(kind: str, **detail: Any) -> None:
            problems.append({"kind": kind, **detail})

        for row in self.db.query(
            "SELECT d.task_id, d.depends_on_id FROM task_deps d"
            " LEFT JOIN tasks t ON t.id = d.task_id"
            " LEFT JOIN tasks p ON p.id = d.depends_on_id"
            " WHERE t.id IS NULL OR p.id IS NULL"
        ):
            add(
                "dangling_dependency",
                task_id=row["task_id"],
                depends_on=row["depends_on_id"],
            )

        for row in self.db.query(
            "SELECT t.id, t.pending_deps,"
            " (SELECT COUNT(*) FROM task_deps d JOIN tasks p ON p.id = d.depends_on_id"
            "  WHERE d.task_id = t.id AND p.state <> 'succeeded') AS actual"
            " FROM tasks t WHERE t.state = 'pending'"
            " AND t.pending_deps <> (SELECT COUNT(*) FROM task_deps d"
            "  JOIN tasks p ON p.id = d.depends_on_id"
            "  WHERE d.task_id = t.id AND p.state <> 'succeeded')"
        ):
            add(
                "pending_deps_drift",
                task_id=row["id"],
                stored=row["pending_deps"],
                actual=row["actual"],
            )

        for row in self.db.query(
            "SELECT t.id, t.state, d.depends_on_id FROM tasks t"
            " JOIN task_deps d ON d.task_id = t.id"
            " JOIN tasks p ON p.id = d.depends_on_id"
            " WHERE t.state IN ('running', 'succeeded') AND p.state <> 'succeeded'"
        ):
            add(
                "ran_with_unmet_dependency",
                task_id=row["id"],
                state=row["state"],
                depends_on=row["depends_on_id"],
            )

        for row in self.db.query(
            "SELECT id FROM tasks WHERE state = 'running'"
            " AND (owner IS NULL OR fencing_token IS NULL OR lease_expires_at IS NULL)"
        ):
            add("running_without_lease", task_id=row["id"])

        for row in self.db.query(
            "SELECT id, fencing_token, owner, lease_expires_at FROM tasks"
            " WHERE state <> 'running' AND fencing_token IS NOT NULL"
        ):
            add("stale_fencing_token", task_id=row["id"], token=row["fencing_token"])

        # claim() skips cancel-flagged rows, so a pending task that still carries
        # the flag can never run and can never be reclaimed: it would wedge the
        # graph forever.
        for row in self.db.query(
            "SELECT id FROM tasks WHERE state = 'pending' AND cancel_requested = 1"
        ):
            add("pending_with_cancel_flag", task_id=row["id"])

        # Parked states are never observed by a claim or heartbeat, so a
        # leftover cancel flag would wedge the task there forever.
        for row in self.db.query(
            "SELECT id, state FROM tasks WHERE state IN ('awaiting_approval', 'unknown')"
            " AND cancel_requested = 1"
        ):
            add(f"{row['state']}_with_cancel_flag", task_id=row["id"])

        # claim() only runs a task when every dependency has succeeded, so a
        # pending task with a failed, cancelled or blocked dependency can never
        # run: a silent hang.
        for row in self.db.query(
            "SELECT t.id AS task_id, d.depends_on_id AS depends_on, p.state AS dep_state"
            " FROM tasks t"
            " JOIN task_deps d ON d.task_id = t.id"
            " JOIN tasks p ON p.id = d.depends_on_id"
            " WHERE t.state = 'pending' AND p.state IN ('failed', 'cancelled', 'blocked')"
        ):
            add(
                "pending_with_dead_dependency",
                task_id=row["task_id"],
                depends_on=row["depends_on"],
                dep_state=row["dep_state"],
            )

        # A task parked for approval must have at least one pending request,
        # otherwise nobody knows what to approve and it waits forever.
        for row in self.db.query(
            "SELECT t.id FROM tasks t WHERE t.state = 'awaiting_approval'"
            " AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.task_id = t.id"
            "   AND a.decision = 'pending')"
        ):
            add("awaiting_approval_without_request", task_id=row["id"])

        # Non-running tasks must not hold lease bookkeeping.
        for row in self.db.query(
            "SELECT id, state FROM tasks WHERE state NOT IN ('running')"
            " AND (owner IS NOT NULL OR lease_expires_at IS NOT NULL)"
        ):
            add("stale_lease", task_id=row["id"], state=row["state"])

        ids = [r["id"] for r in self.db.query("SELECT id FROM tasks")]
        edges = [
            (r["task_id"], r["depends_on_id"])
            for r in self.db.query("SELECT task_id, depends_on_id FROM task_deps")
        ]
        cycle = find_cycle(ids, edges)
        if cycle is not None:
            add("cycle", cycle=cycle)

        return problems
