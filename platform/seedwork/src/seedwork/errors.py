"""Unified platform error contract: ErrorCategory, DomainErrorProtocol, and typed frozen errors."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

from seedwork.types import ReadOnlyJsonValue, freeze_json_mapping


class ErrorCategory(StrEnum):
    """Closed, HTTP-agnostic semantic error taxonomy shared across all bounded contexts."""

    VALIDATION = "VALIDATION"
    NOT_FOUND = "NOT_FOUND"
    CONFLICT = "CONFLICT"
    AUTHENTICATION = "AUTHENTICATION"
    AUTHORIZATION = "AUTHORIZATION"
    PAYLOAD_TOO_LARGE = "PAYLOAD_TOO_LARGE"
    RATE_LIMITED = "RATE_LIMITED"
    TRANSIENT = "TRANSIENT"
    UPSTREAM_FAILURE = "UPSTREAM_FAILURE"
    INTERNAL = "INTERNAL"


_DEFAULT_RETRYABLE_CATEGORIES: frozenset[ErrorCategory] = frozenset(
    {ErrorCategory.RATE_LIMITED, ErrorCategory.TRANSIENT}
)


class DomainErrorProtocol(Protocol):
    """Structural contract satisfied by every first-class error value object across the platform."""

    @property
    def code(self) -> str: ...

    @property
    def message(self) -> str: ...

    @property
    def category(self) -> ErrorCategory: ...

    @property
    def remediation_hint(self) -> str: ...

    @property
    def retryable(self) -> bool: ...

    @property
    def retry_after_seconds(self) -> float | None: ...

    @property
    def details(self) -> Mapping[str, ReadOnlyJsonValue]: ...


@dataclass(frozen=True, kw_only=True)
class DomainError:
    """Immutable base value object for all known domain and operational failures.

    Requires an explicit ``category`` so callers must declare failure semantics
    (or instantiate one of the 10 semantic subclasses below).
    """

    code: str
    message: str
    category: ErrorCategory
    remediation_hint: str = ""
    retryable: bool = field(init=False)
    retry_after_seconds: float | None = None
    details: Mapping[str, ReadOnlyJsonValue] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        if not self.code.strip():
            raise ValueError("DomainError.code must be non-empty.")
        if not self.message.strip():
            raise ValueError("DomainError.message must be non-empty.")
        effective_retryable = self.category in _DEFAULT_RETRYABLE_CATEGORIES
        object.__setattr__(self, "retryable", effective_retryable)
        object.__setattr__(self, "details", freeze_json_mapping(self.details))
        if self.category is ErrorCategory.RATE_LIMITED and self.retry_after_seconds is None:
            raise ValueError("RATE_LIMITED DomainError requires retry_after_seconds.")
        if self.retry_after_seconds is not None:
            if (
                isinstance(self.retry_after_seconds, bool)
                or not math.isfinite(self.retry_after_seconds)
                or self.retry_after_seconds < 0.0
            ):
                raise ValueError("retry_after_seconds must be a finite non-negative float")
            if not effective_retryable:
                raise ValueError("retry_after_seconds cannot be set on a non-retryable DomainError")


@dataclass(frozen=True, kw_only=True)
class ValidationError(DomainError):
    """Non-retryable input, schema, policy, or invariant validation failure."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.VALIDATION)
    retryable: bool = field(init=False, default=False)


@dataclass(frozen=True, kw_only=True)
class NotFoundError(DomainError):
    """Non-retryable missing entity, object, or resource failure."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.NOT_FOUND)
    retryable: bool = field(init=False, default=False)


@dataclass(frozen=True, kw_only=True)
class ConflictError(DomainError):
    """Non-retryable duplicate key, idempotency mismatch, or illegal state transition."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.CONFLICT)
    retryable: bool = field(init=False, default=False)


@dataclass(frozen=True, kw_only=True)
class AuthenticationError(DomainError):
    """Non-retryable authentication failure (missing/expired token, invalid signature)."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.AUTHENTICATION)
    retryable: bool = field(init=False, default=False)


@dataclass(frozen=True, kw_only=True)
class AuthorizationError(DomainError):
    """Non-retryable authorization failure (valid identity lacking required permissions)."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.AUTHORIZATION)
    retryable: bool = field(init=False, default=False)


@dataclass(frozen=True, kw_only=True)
class PayloadTooLargeError(DomainError):
    """Non-retryable payload size or decompression bound violation."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.PAYLOAD_TOO_LARGE)
    retryable: bool = field(init=False, default=False)


@dataclass(frozen=True, kw_only=True)
class RateLimitedError(DomainError):
    """Retryable rate-limiting / backpressure failure carrying a required retry delay."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.RATE_LIMITED)
    retryable: bool = field(init=False, default=True)
    retry_after_seconds: float


@dataclass(frozen=True, kw_only=True)
class TransientError(DomainError):
    """Retryable transient infrastructure, network, or upstream availability failure."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.TRANSIENT)
    retryable: bool = field(init=False, default=True)


@dataclass(frozen=True, kw_only=True)
class UpstreamFailureError(DomainError):
    """Non-retryable downstream failure, corrupt artifact, or malformed external response."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.UPSTREAM_FAILURE)
    retryable: bool = field(init=False, default=False)


@dataclass(frozen=True, kw_only=True)
class InternalError(DomainError):
    """Non-retryable internal configuration or unexpected platform state failure."""

    category: ErrorCategory = field(init=False, default=ErrorCategory.INTERNAL)
    retryable: bool = field(init=False, default=False)
