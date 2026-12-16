"""CrashFlow - crash-safe execution engine for graphs of dependent tasks.

The stable integration surface for external agents is exported here:

* :class:`TaskStore`, :class:`TaskSpec`, :class:`TaskState`, :class:`TaskRow`
* :class:`Worker`, :class:`WorkerConfig`, :class:`WorkerStats`
* :class:`HandlerRegistry`, :func:`default_registry`
* :class:`ExecutionContext` and the exception hierarchy, including
  :class:`ApprovalPending`, :class:`ApprovalDenied` and :class:`UncertainOutcome`

See ``docs/INTEGRATION.md`` for the contract and examples.
"""

from crashflow.context import ExecutionContext
from crashflow.db import Database
from crashflow.errors import (
    ApprovalDenied,
    ApprovalPending,
    CorruptState,
    CrashFlowError,
    CycleDetected,
    DuplicateTask,
    ExternalUnavailable,
    HandlerError,
    InvalidTask,
    LeaseLost,
    PermanentError,
    RetryableError,
    StaleFencingToken,
    TaskCancelled,
    TaskNotFound,
    UncertainOutcome,
)
from crashflow.handlers import Handler, HandlerRegistry, default_registry
from crashflow.models import ClaimedTask, TaskRow, TaskSpec, TaskState
from crashflow.store import TaskStore
from crashflow.worker import Worker, WorkerConfig, WorkerStats

__all__ = [
    "ApprovalDenied",
    "ApprovalPending",
    "ClaimedTask",
    "CorruptState",
    "CrashFlowError",
    "CycleDetected",
    "Database",
    "DuplicateTask",
    "ExecutionContext",
    "ExternalUnavailable",
    "Handler",
    "HandlerError",
    "HandlerRegistry",
    "InvalidTask",
    "LeaseLost",
    "PermanentError",
    "RetryableError",
    "StaleFencingToken",
    "TaskCancelled",
    "TaskNotFound",
    "TaskRow",
    "TaskSpec",
    "TaskState",
    "TaskStore",
    "UncertainOutcome",
    "Worker",
    "WorkerConfig",
    "WorkerStats",
    "__version__",
    "default_registry",
]

__version__ = "0.2.0-alpha.2"
