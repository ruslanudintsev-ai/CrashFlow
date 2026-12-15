"""CrashFlow - crash-safe execution engine for graphs of dependent tasks.

Public surface is intentionally small; see :mod:`crashflow.store` for the
persistence layer and :mod:`crashflow.worker` for the execution loop.
"""

from crashflow.errors import (
    CrashFlowError,
    CycleDetected,
    DuplicateTask,
    ExternalUnavailable,
    HandlerError,
    LeaseLost,
    StaleFencingToken,
    TaskCancelled,
    TaskNotFound,
)

__all__ = [
    "CrashFlowError",
    "CycleDetected",
    "DuplicateTask",
    "ExternalUnavailable",
    "HandlerError",
    "LeaseLost",
    "StaleFencingToken",
    "TaskCancelled",
    "TaskNotFound",
    "__version__",
]

__version__ = "0.1.0-alpha"
