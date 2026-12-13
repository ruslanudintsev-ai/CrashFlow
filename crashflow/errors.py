"""Exception hierarchy.

Every exception that crosses a module boundary is defined here so that callers
can decide, without string matching, whether an error means "the task failed"
or "the worker lost the right to act on this task".
"""


class CrashFlowError(Exception):
    """Base class for all CrashFlow errors."""


class TaskNotFound(CrashFlowError):
    """Referenced task id does not exist."""


class DuplicateTask(CrashFlowError):
    """A task with the same id or idempotency key already exists with different content."""


class CycleDetected(CrashFlowError):
    """Adding the requested dependency edges would make the graph cyclic."""

    def __init__(self, cycle: list[str]) -> None:
        self.cycle = cycle
        super().__init__("dependency cycle detected: " + " -> ".join(cycle))


class InvalidTask(CrashFlowError):
    """Task specification is malformed (unknown dependency, bad payload, ...)."""


class LeaseLost(CrashFlowError):
    """The worker no longer owns the lease for this task.

    Raised inside a handler by ``ExecutionContext.check()``. The worker must
    abandon the task without writing anything: its fencing token is stale and
    every write would be rejected anyway.
    """


class TaskCancelled(CrashFlowError):
    """Cancellation was requested for this task."""


class HandlerError(CrashFlowError):
    """A handler reported a failure that should count against the retry budget."""


class RetryableError(HandlerError):
    """A failure that should be retried even though it is not a generic exception."""


class PermanentError(HandlerError):
    """A failure that must not be retried; the task fails immediately."""


class ExternalUnavailable(HandlerError):
    """The external service refused or failed the operation before applying it."""


class StaleFencingToken(CrashFlowError):
    """The external service rejected the operation because the token is stale."""

    def __init__(self, key: str, token: int, seen: int) -> None:
        self.key = key
        self.token = token
        self.seen = seen
        super().__init__(
            f"fencing token {token} for {key!r} is older than the last seen token {seen}"
        )


class CorruptState(CrashFlowError):
    """The store detected an invariant violation and refuses to continue."""
