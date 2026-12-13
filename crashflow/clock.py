"""Time sources.

All persisted timestamps are integer milliseconds since the Unix epoch. Tests
inject :class:`ManualClock` so that lease expiry, backoff and priority aging are
deterministic instead of depending on wall-clock sleeps.
"""

from __future__ import annotations

import threading
import time

MS = 1000


class Clock:
    """Wall clock expressed in integer milliseconds."""

    def now_ms(self) -> int:  # pragma: no cover - trivial
        return int(time.time() * MS)


class ManualClock(Clock):
    """Deterministic clock for tests; only moves when told to."""

    def __init__(self, start_ms: int = 1_700_000_000_000) -> None:
        self._now = start_ms
        self._lock = threading.Lock()

    def now_ms(self) -> int:
        with self._lock:
            return self._now

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("clock cannot move backwards")
        with self._lock:
            self._now += delta_ms
            return self._now

    def set(self, value_ms: int) -> None:
        with self._lock:
            self._now = value_ms
