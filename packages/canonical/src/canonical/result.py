"""First-class Result[T, E] error handling for pure Integrena domain and application logic."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class DomainError:
    """Typed domain failure value object carrying machine code, remediation hint, and retry metadata."""

    code: str
    message: str
    remediation_hint: str = ""
    retryable: bool | None = None
    retry_after_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.retry_after_seconds is not None:
            if (
                isinstance(self.retry_after_seconds, bool)
                or not math.isfinite(self.retry_after_seconds)
                or self.retry_after_seconds < 0.0
            ):
                raise ValueError("retry_after_seconds must be a finite non-negative float")
            if self.retryable is False:
                raise ValueError("retry_after_seconds cannot be set on a non-retryable DomainError")


class _MissingType:
    """Internal sentinel distinguishing missing Result slot from a legitimate None value."""


_MISSING = _MissingType()


@dataclass(frozen=True)
class Result[T, E]:
    """Explicit outcome container eliminating exceptions for expected domain failures."""

    _value: T | _MissingType = _MISSING
    _error: E | _MissingType = _MISSING

    def __post_init__(self) -> None:
        has_value = not isinstance(self._value, _MissingType)
        has_error = not isinstance(self._error, _MissingType)
        if has_value == has_error:
            raise ValueError("Result must contain exactly one of value or error.")

    @classmethod
    def ok(cls, value: T) -> Result[T, E]:
        return cls(_value=value, _error=_MISSING)

    @classmethod
    def fail(cls, error: E) -> Result[T, E]:
        return cls(_value=_MISSING, _error=error)

    @property
    def is_ok(self) -> bool:
        return not isinstance(self._value, _MissingType)

    @property
    def is_err(self) -> bool:
        return not isinstance(self._error, _MissingType)

    def unwrap(self) -> T:
        if isinstance(self._value, _MissingType):
            raise ValueError(f"Cannot unwrap failed Result: {self._error!r}")
        return self._value

    def unwrap_err(self) -> E:
        if isinstance(self._error, _MissingType):
            raise ValueError("Cannot unwrap_err on successful Result.")
        return self._error
