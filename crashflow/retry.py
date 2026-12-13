"""Retry policy: exponential backoff with full-range jitter.

Delays are computed in milliseconds because every persisted timestamp in
CrashFlow is an integer millisecond value.
"""

from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    base_ms: int = 200
    factor: float = 2.0
    max_ms: int = 60_000
    jitter: float = 0.2

    def __post_init__(self) -> None:
        if self.base_ms < 0:
            raise ValueError("base_ms must be >= 0")
        if self.factor < 1:
            raise ValueError("factor must be >= 1")
        if self.max_ms < self.base_ms:
            raise ValueError("max_ms must be >= base_ms")
        if not 0.0 <= self.jitter <= 1.0:
            raise ValueError("jitter must be within [0, 1]")

    def raw_delay_ms(self, attempt: int) -> int:
        """Deterministic backoff for the ``attempt``-th failure (1-based)."""
        exponent = max(0, attempt - 1)
        # Cap the exponent before exponentiating so a large attempt count cannot
        # overflow into a float inf and produce a nonsense delay.
        capped = min(exponent, 64)
        delay = self.base_ms * (self.factor**capped)
        return int(min(float(self.max_ms), delay))

    def delay_ms(self, attempt: int, rng: random.Random | None = None) -> int:
        rng = rng or random
        raw = self.raw_delay_ms(attempt)
        if self.jitter == 0.0 or raw == 0:
            return raw
        spread = raw * self.jitter
        jittered = raw + rng.uniform(-spread, spread)
        return int(max(0.0, min(float(self.max_ms), jittered)))
