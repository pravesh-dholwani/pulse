"""Retry policy: strategy + base/factor/cap/jitter/max_attempts.

``Settings.default_policy`` is the system-wide default; each endpoint may store
a partial override in ``endpoints.retry_policy`` (JSONB), merged onto the
default by :func:`resolve_policy`.
"""
import random
from dataclasses import dataclass, replace
from datetime import timedelta
from enum import Enum


class Strategy(str, Enum):
    EXPONENTIAL = "exponential"
    LINEAR = "linear"
    FIXED = "fixed"


@dataclass(frozen=True)
class RetryPolicy:
    strategy: Strategy = Strategy.EXPONENTIAL
    base_s: float = 10.0
    factor: float = 2.0           # growth per attempt (exponential)
    cap_s: float = 21_600.0       # max single delay (6h)
    jitter_s: float = 5.0
    max_attempts: int = 12

    def __post_init__(self):
        if self.base_s <= 0:         raise ValueError("base_s must be > 0")
        if self.factor < 1:          raise ValueError("factor must be >= 1")
        if self.cap_s < self.base_s: raise ValueError("cap_s must be >= base_s")
        if self.jitter_s < 0:        raise ValueError("jitter_s must be >= 0")
        if self.max_attempts < 1:    raise ValueError("max_attempts must be >= 1")

    def delay(self, attempt_count: int) -> timedelta:
        """attempt_count = number of attempts already made (0 for the first retry)."""
        if self.strategy is Strategy.FIXED:
            base = self.base_s
        elif self.strategy is Strategy.LINEAR:
            base = self.base_s * (attempt_count + 1)
        else:  # EXPONENTIAL
            base = self.base_s * (self.factor ** attempt_count)
        return timedelta(seconds=min(self.cap_s, base) + random.uniform(0, self.jitter_s))

    def is_exhausted(self, attempt_no: int) -> bool:
        return attempt_no >= self.max_attempts


def resolve_policy(override: dict | None, default: RetryPolicy) -> RetryPolicy:
    """Merge a per-endpoint override (any subset of fields) onto the system default.

    Re-runs validation, so bad values raise ValueError at set time and at use time.
    """
    if not override:
        return default
    fields: dict = {}
    if "strategy" in override:     fields["strategy"] = Strategy(override["strategy"])
    for k in ("base_s", "factor", "cap_s", "jitter_s"):
        if k in override:          fields[k] = float(override[k])
    if "max_attempts" in override: fields["max_attempts"] = int(override["max_attempts"])
    return replace(default, **fields)   # replace() re-runs __post_init__ validation
