"""Process-isolated handler runtime.

A handler registered through :meth:`crashflow.handlers.HandlerRegistry.register_isolated`
is executed in a child process started with ``python -c`` (see
:func:`crashflow.isolate.build_child_argv`). The parent worker and the child
speak a line-delimited JSON protocol
over the child's stdin/stdout:

* child -> parent requests: ``hello``, ``check``, ``call_external``,
  ``save_state``, ``begin_effect``, ``end_effect``, ``require_approval``;
* parent -> child replies: ``{"ok": true, "value": ...}`` or
  ``{"ok": false, "error": "<ExceptionClass>", "message": ...}``;
* final child -> parent message: ``{"op": "result", "result": ..., "notes": ...}``
  or ``{"op": "error", "error": "<ExceptionClass>", "message": ...}``.

The database is only ever touched by the parent: every state mutation still
goes through the same fenced :class:`~crashflow.store.TaskStore` calls the
in-process context uses. The point of the extra process is *stopping power*:
the parent owns the child's PID and can ``kill()`` it when the lease times out,
is cancelled or is lost, which is impossible for a Python thread.

The child's real stdout is redirected to stderr before any user code runs, so
``print()`` inside a handler cannot corrupt the protocol; the original stdout
descriptor is reserved for protocol frames.
"""

from __future__ import annotations

import json
import os
import sys
import time
from typing import Any

_CHANNEL_ENV = "CRASHFLOW_ISOLATE_PYTHONPATH"

# The child inherits the worker's sys.path through the environment so handler
# modules importable by the worker (checkouts, test packages) are importable
# here too, regardless of the child's working directory.
_channel_path = os.environ.get(_CHANNEL_ENV, "")
if _channel_path:
    for _entry in reversed(_channel_path.split(os.pathsep)):
        if _entry and _entry not in sys.path:
            sys.path.insert(0, _entry)

from crashflow.errors import (  # noqa: E402 - sys.path is adjusted above first
    ApprovalDenied,
    ApprovalPending,
    CrashFlowError,
    ExternalUnavailable,
    HandlerError,
    LeaseLost,
    PermanentError,
    RetryableError,
    StaleFencingToken,
    TaskCancelled,
    UncertainOutcome,
)

# Exception classes that can cross the process boundary and be re-created in
# the parent with the same semantics (retry vs permanent vs unknown outcome).
_TRANSFERABLE: dict[str, type[BaseException]] = {
    cls.__name__: cls
    for cls in (
        ApprovalDenied,
        ApprovalPending,
        CrashFlowError,
        ExternalUnavailable,
        HandlerError,
        LeaseLost,
        PermanentError,
        RetryableError,
        TaskCancelled,
        UncertainOutcome,
    )
}


def error_payload(exc: BaseException) -> dict:
    """Serialise an exception into a protocol error frame."""
    payload: dict[str, Any] = {
        "error": type(exc).__name__,
        "message": str(exc),
    }
    details = getattr(exc, "details", None)
    if details:
        payload["details"] = details
    action = getattr(exc, "action", None)
    if action is not None:
        payload["action"] = action
    return payload


def exception_from_error(
    kind: str,
    message: str,
    *,
    details: dict | None = None,
    action: str | None = None,
) -> BaseException:
    """Re-create an exception raised on the other side of the pipe."""
    if kind == "ApprovalPending":
        return ApprovalPending(action or message or "approval")
    if kind == "ApprovalDenied":
        return ApprovalDenied(action or message or "approval")
    if kind == "UncertainOutcome":
        return UncertainOutcome(message, details)
    if kind == "ValueError":
        return ValueError(message)
    if kind == "TypeError":
        return TypeError(message)
    cls = _TRANSFERABLE.get(kind)
    if cls is not None:
        try:
            if issubclass(cls, StaleFencingToken):  # pragma: no cover - not transferred
                return HandlerError(f"{kind}: {message}")
            return cls(message)
        except Exception:  # pragma: no cover - defensive
            pass
    return HandlerError(f"{kind}: {message}")


def child_env() -> dict[str, str]:
    """Environment for the child: inherit ours and share ``sys.path``.

    Sharing ``sys.path`` means a handler module importable by the worker is
    importable by the child too, including ``tests.*`` modules during a test
    run and source checkouts that are not installed.
    """
    env = dict(os.environ)
    ours = [entry for entry in sys.path if entry]
    existing = env.get(_CHANNEL_ENV, "")
    parts = ours + ([existing] if existing else [])
    env[_CHANNEL_ENV] = os.pathsep.join(parts)
    return env


def build_child_argv(target: str) -> list[str]:
    # ``-c`` instead of ``-m crashflow.isolate``: importing the ``crashflow``
    # package already imports this module, and running it through runpy would
    # emit a spurious double-import warning on every task.
    bootstrap = "import sys; from crashflow.isolate import main; sys.exit(main(sys.argv[1:]))"
    return [sys.executable, "-c", bootstrap, target]


# --------------------------------------------------------------------- child


class _ParentGone(Exception):
    """The parent worker closed the pipe (it died or killed us)."""


class _RemoteContext:
    """Child-side stand-in for :class:`crashflow.context.ExecutionContext`."""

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
        "state",
        "notes",
        "_in",
        "_out",
    )

    def __init__(self, meta: dict, proto_in: Any, proto_out: Any) -> None:
        self.task_id = meta["task_id"]
        self.task_type = meta["task_type"]
        self.payload = meta["payload"]
        self.attempt = meta["attempt"]
        self.runs = meta["runs"]
        self.fencing_token = meta["fencing_token"]
        self.idempotency_key = meta["idempotency_key"]
        self.worker_id = meta["worker_id"]
        self.lease_ms = meta["lease_ms"]
        self.state = meta.get("checkpoint")
        if self.state is None:
            self.state = {}
        self.notes: dict[str, Any] = {}
        self._in = proto_in
        self._out = proto_out

    # --------------------------------------------------------------- channel

    def _write(self, frame: dict) -> None:
        try:
            line = json.dumps(frame, separators=(",", ":"), default=str)
        except (TypeError, ValueError, RecursionError) as exc:
            raise HandlerError(f"value is not JSON-serialisable: {exc}") from exc
        try:
            self._out.write(line + "\n")
            self._out.flush()
        except (OSError, ValueError) as exc:
            raise _ParentGone(str(exc)) from exc

    def _rpc(self, frame: dict) -> Any:
        try:
            self._write(frame)
            line = self._in.readline()
        except _ParentGone as exc:
            raise LeaseLost("worker channel is gone") from exc
        if not line:
            raise LeaseLost("worker channel is gone")
        try:
            resp = json.loads(line)
        except json.JSONDecodeError as exc:  # pragma: no cover - protocol corruption
            raise HandlerError(f"invalid reply from worker: {exc}") from exc
        if resp.get("ok"):
            return resp.get("value")
        raise exception_from_error(
            str(resp.get("error", "HandlerError")),
            str(resp.get("message", "")),
            details=resp.get("details"),
            action=resp.get("action"),
        )

    # --------------------------------------------------------------- context

    def check(self) -> None:
        self._rpc({"op": "check"})

    def sleep(self, ms: int, *, chunk_ms: int = 50) -> None:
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
        return int(time.time() * 1000)

    def note(self, key: str, value: Any) -> None:
        self.notes[key] = value

    def save_state(self, state: Any = None) -> None:
        if state is not None:
            self.state = state
        try:
            json.dumps(self.state, separators=(",", ":"), default=str)
        except (TypeError, ValueError, RecursionError) as exc:
            raise HandlerError(f"checkpoint is not JSON-serialisable: {exc}") from exc
        self._rpc({"op": "save_state", "state": self.state})

    def call_external(
        self, operation: str, params: dict | None = None, *, suffix: str = ""
    ) -> dict:
        return self._rpc(
            {
                "op": "call_external",
                "operation": operation,
                "params": params or {},
                "suffix": suffix,
            }
        )

    def begin_uncertain_effect(self, effect: str, details: dict | None = None) -> None:
        if not isinstance(effect, str) or not effect.strip():
            raise HandlerError("effect name must be non-empty")
        self._rpc({"op": "begin_effect", "effect": effect, "details": details or {}})

    def end_uncertain_effect(self, effect: str, state: Any = None) -> None:
        frame: dict[str, Any] = {"op": "end_effect", "effect": effect}
        has_state = state is not None
        if has_state:
            try:
                json.dumps(state, separators=(",", ":"), default=str)
            except (TypeError, ValueError, RecursionError) as exc:
                raise HandlerError(f"checkpoint is not JSON-serialisable: {exc}") from exc
            frame["state"] = state
        if not isinstance(effect, str) or not effect.strip():
            raise HandlerError("effect name must be non-empty")
        self._rpc(frame)
        if has_state:
            self.state = state

    def require_approval(self, action: str, details: dict | None = None) -> None:
        self._rpc({"op": "require_approval", "action": action, "details": details or {}})


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    target = args[0] if args else ""

    # Reserve the real stdout for protocol frames and point fd 1 at stderr so
    # handler print() output cannot corrupt the channel.
    try:
        sys.stdout.flush()
    except Exception:  # pragma: no cover - closed stdout
        pass
    proto_fd = os.dup(1)
    os.dup2(2, 1)
    proto_out = os.fdopen(proto_fd, "w", encoding="utf-8", newline="\n", buffering=1)
    proto_in = sys.stdin
    try:
        proto_in.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    except Exception:  # pragma: no cover - replacement streams in tests
        pass

    def send(frame: dict) -> bool:
        try:
            proto_out.write(json.dumps(frame, separators=(",", ":"), default=str) + "\n")
            proto_out.flush()
            return True
        except Exception:
            return False

    try:
        from crashflow.handlers import load_handler

        handler = load_handler(target)
    except BaseException as exc:
        send({"op": "error", **error_payload(exc)})
        return 2

    try:
        send({"op": "hello"})
        line = proto_in.readline()
        if not line:
            return 3
        hello = json.loads(line)
        ctx = _RemoteContext(hello["meta"], proto_in, proto_out)
    except BaseException as exc:  # pragma: no cover - handshake failure
        send({"op": "error", **error_payload(exc)})
        return 3

    try:
        result = handler(ctx)
    except BaseException as exc:
        send({"op": "error", **error_payload(exc)})
        return 1

    try:
        payload = json.dumps(
            {"op": "result", "result": result, "notes": ctx.notes},
            separators=(",", ":"),
            default=str,
        )
    except BaseException as exc:
        send({"op": "error", **error_payload(exc)})
        return 1
    try:
        proto_out.write(payload + "\n")
        proto_out.flush()
    except Exception:  # pragma: no cover - parent already gone
        return 4
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised via subprocess
    raise SystemExit(main())
