"""Built-in task handlers and the registry that maps a task type to a callable.

A handler is ``(ExecutionContext) -> JSON-serialisable result``. It must call
``ctx.check()`` at least every few hundred milliseconds so that cancellation
and lease loss take effect; the built-ins all do.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from typing import Any

from crashflow.context import ExecutionContext
from crashflow.errors import HandlerError

Handler = Callable[[ExecutionContext], Any]


class HandlerRegistry:
    """Name -> handler mapping; extensible so tests can add their own."""

    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def register(self, name: str, handler: Handler | None = None) -> Any:
        if handler is None:

            def decorator(fn: Handler) -> Handler:
                self._handlers[name] = fn
                return fn

            return decorator
        self._handlers[name] = handler
        return handler

    def get(self, name: str) -> Handler:
        try:
            return self._handlers[name]
        except KeyError:
            raise HandlerError(f"no handler registered for task type {name!r}") from None

    def __contains__(self, name: object) -> bool:
        return name in self._handlers

    def names(self) -> list[str]:
        return sorted(self._handlers)


# --------------------------------------------------------------------- built-ins


def handle_noop(ctx: ExecutionContext) -> dict:
    ctx.check()
    return {"noop": True}


def handle_sleep(ctx: ExecutionContext) -> dict:
    ms = int(ctx.payload.get("ms", 0))
    ctx.sleep(ms)
    return {"slept_ms": ms}


def handle_compute(ctx: ExecutionContext) -> dict:
    """Deterministic CPU work; the digest is a stable function of the payload."""
    iterations = int(ctx.payload.get("iterations", 1000))
    seed = str(ctx.payload.get("seed", ctx.task_id)).encode("utf-8")
    digest = hashlib.sha256(seed).digest()
    for i in range(iterations):
        digest = hashlib.sha256(digest + i.to_bytes(8, "little")).digest()
        if i % 2048 == 0:
            ctx.check()
    ctx.check()
    return {"digest": digest.hex()[:32], "iterations": iterations}


def handle_echo(ctx: ExecutionContext) -> dict:
    ctx.check()
    return dict(ctx.payload)


def handle_external(ctx: ExecutionContext) -> dict:
    operation = str(ctx.payload.get("operation", "noop"))
    params = ctx.payload.get("params") or {}
    suffix = str(ctx.payload.get("suffix", ""))
    response = ctx.call_external(operation, params, suffix=suffix)
    return {"external": response}


def handle_always_fail(ctx: ExecutionContext) -> dict:
    ctx.check()
    raise HandlerError(str(ctx.payload.get("message", "always_fail handler")))


def handle_flaky(ctx: ExecutionContext) -> dict:
    """Fails while ``attempt < fail_times``, then succeeds.

    ``ctx.attempt`` is the number of failures already recorded, so a task with
    ``fail_times=2`` needs three executions in total.
    """
    ctx.check()
    fail_times = int(ctx.payload.get("fail_times", 1))
    if ctx.attempt < fail_times:
        raise HandlerError(f"flaky failure {ctx.attempt + 1} of {fail_times}")
    return {"succeeded_on_attempt": ctx.attempt + 1}


def handle_hang(ctx: ExecutionContext) -> dict:
    """Never completes on its own.

    Only cancellation, lease loss or the worker-side task timeout can end it.
    Used to prove that a hung task cannot wedge the system forever.
    """
    while True:
        ctx.sleep(1_000, chunk_ms=100)


def default_registry() -> HandlerRegistry:
    registry = HandlerRegistry()
    registry.register("noop", handle_noop)
    registry.register("sleep", handle_sleep)
    registry.register("compute", handle_compute)
    registry.register("echo", handle_echo)
    registry.register("external", handle_external)
    registry.register("always_fail", handle_always_fail)
    registry.register("flaky", handle_flaky)
    registry.register("hang", handle_hang)
    return registry
