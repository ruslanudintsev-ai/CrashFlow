"""Value objects shared by the store, the worker and the CLI."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import StrEnum


class TaskState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    AWAITING_APPROVAL = "awaiting_approval"
    UNKNOWN = "unknown"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    BLOCKED = "blocked"

    @property
    def terminal(self) -> bool:
        return self in _TERMINAL


_TERMINAL = frozenset(
    {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED, TaskState.BLOCKED}
)


@dataclass(frozen=True, slots=True)
class TaskSpec:
    """User-supplied description of a task to enqueue."""

    id: str
    type: str
    payload: dict = field(default_factory=dict)
    deps: tuple[str, ...] = ()
    priority: int = 0
    max_attempts: int = 3
    max_reclaims: int = 100
    lease_ms: int | None = None
    timeout_ms: int | None = None
    idempotency_key: str | None = None
    delay_ms: int = 0

    def __post_init__(self) -> None:
        if not self.id or not isinstance(self.id, str):
            raise ValueError("task id must be a non-empty string")
        if not self.type or not isinstance(self.type, str):
            raise ValueError("task type must be a non-empty string")
        if not isinstance(self.max_attempts, int) or self.max_attempts < 1:
            raise ValueError("max_attempts must be an integer >= 1")
        if not isinstance(self.max_reclaims, int) or self.max_reclaims < 0:
            raise ValueError("max_reclaims must be an integer >= 0")
        if self.lease_ms is not None and (
            not isinstance(self.lease_ms, int) or self.lease_ms <= 0
        ):
            raise ValueError("lease_ms must be an integer > 0")
        if self.timeout_ms is not None and (
            not isinstance(self.timeout_ms, int) or self.timeout_ms <= 0
        ):
            raise ValueError("timeout_ms must be an integer > 0")
        if isinstance(self.deps, str):
            raise ValueError("deps must be a sequence of task ids, not a string")
        try:
            deps = tuple(dict.fromkeys(self.deps))
        except TypeError as exc:
            raise ValueError("deps must be a sequence of task ids") from exc
        if not all(isinstance(dep, str) and dep for dep in deps):
            raise ValueError("deps must be non-empty task id strings")
        payload = self.payload if self.payload is not None else {}
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")
        object.__setattr__(self, "deps", deps)
        object.__setattr__(self, "payload", dict(payload))

    @property
    def resolved_idempotency_key(self) -> str:
        """Stable across retries and restarts; this is what protects external effects."""
        return self.idempotency_key or f"task:{self.id}"

    def to_json(self) -> str:
        return json.dumps(
            {
                "id": self.id,
                "type": self.type,
                "payload": self.payload,
                "deps": list(self.deps),
                "priority": self.priority,
                "max_attempts": self.max_attempts,
                "max_reclaims": self.max_reclaims,
                "lease_ms": self.lease_ms,
                "timeout_ms": self.timeout_ms,
                "idempotency_key": self.idempotency_key,
                "delay_ms": self.delay_ms,
            },
            separators=(",", ":"),
            sort_keys=True,
        )

    @classmethod
    def from_json(cls, raw: str) -> TaskSpec:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid task JSON: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError("a task spec must be a JSON object")
        try:
            task_id = data["id"]
            task_type = data["type"]
        except KeyError as exc:
            raise ValueError(
                f"task spec is missing required field {exc.args[0]!r}"
            ) from exc
        deps = data.get("deps")
        if deps is None:
            deps = ()
        elif not isinstance(deps, list):
            raise ValueError("deps must be a JSON array of task ids")
        try:
            return cls(
                id=task_id,
                type=task_type,
                payload=data.get("payload"),
                deps=tuple(deps),
                priority=int(data.get("priority", 0)),
                max_attempts=int(data.get("max_attempts", 3)),
                max_reclaims=int(data.get("max_reclaims", 100)),
                lease_ms=data.get("lease_ms"),
                timeout_ms=data.get("timeout_ms"),
                idempotency_key=data.get("idempotency_key"),
                delay_ms=int(data.get("delay_ms", 0)),
            )
        except TypeError as exc:
            raise ValueError(f"invalid task spec: {exc}") from exc


@dataclass(frozen=True, slots=True)
class ClaimedTask:
    """A lease handed to a worker, together with everything needed to run it."""

    id: str
    type: str
    payload: dict
    attempt: int
    runs: int
    fencing_token: int
    lease_ms: int
    lease_expires_at: int
    idempotency_key: str
    priority: int
    timeout_ms: int | None = None
    checkpoint: dict = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class TaskRow:
    """Read model used by ``status``/``events`` and by the audit tooling."""

    id: str
    type: str
    payload: dict
    state: TaskState
    priority: int
    pending_deps: int
    attempt: int
    max_attempts: int
    reclaims: int
    max_reclaims: int
    runs: int
    owner: str | None
    fencing_token: int | None
    lease_expires_at: int | None
    lease_ms: int | None
    timeout_ms: int | None
    next_run_at: int
    idempotency_key: str
    cancel_requested: bool
    created_at: int
    updated_at: int
    started_at: int | None
    finished_at: int | None
    result: dict | None
    error: str | None
    deps: tuple[str, ...] = ()

    @classmethod
    def from_row(cls, row, deps: tuple[str, ...] = ()) -> TaskRow:
        return cls(
            id=row["id"],
            type=row["type"],
            payload=json.loads(row["payload"]) if row["payload"] else {},
            state=TaskState(row["state"]),
            priority=row["priority"],
            pending_deps=row["pending_deps"],
            attempt=row["attempt"],
            max_attempts=row["max_attempts"],
            reclaims=row["reclaims"],
            max_reclaims=row["max_reclaims"],
            runs=row["runs"],
            owner=row["owner"],
            fencing_token=row["fencing_token"],
            lease_expires_at=row["lease_expires_at"],
            lease_ms=row["lease_ms"],
            timeout_ms=row["timeout_ms"],
            next_run_at=row["next_run_at"],
            idempotency_key=row["idempotency_key"],
            cancel_requested=bool(row["cancel_requested"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            started_at=row["started_at"],
            finished_at=row["finished_at"],
            result=json.loads(row["result"]) if row["result"] else None,
            error=row["error"],
            deps=deps,
        )

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "type": self.type,
            "payload": self.payload,
            "state": str(self.state),
            "priority": self.priority,
            "pending_deps": self.pending_deps,
            "attempt": self.attempt,
            "max_attempts": self.max_attempts,
            "reclaims": self.reclaims,
            "max_reclaims": self.max_reclaims,
            "runs": self.runs,
            "owner": self.owner,
            "fencing_token": self.fencing_token,
            "lease_expires_at": self.lease_expires_at,
            "lease_ms": self.lease_ms,
            "timeout_ms": self.timeout_ms,
            "next_run_at": self.next_run_at,
            "idempotency_key": self.idempotency_key,
            "cancel_requested": self.cancel_requested,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "result": self.result,
            "error": self.error,
            "deps": list(self.deps),
        }
