"""Shared Temporal activity error mapping translating DomainError into ApplicationError."""

from __future__ import annotations

from typing import NoReturn

from canonical import DomainError
from temporal.errors import (
    raise_temporal_non_retryable_error,
    raise_temporal_rate_limit_error,
    raise_temporal_retryable_error,
)

_RATE_LIMIT_CODES: frozenset[str] = frozenset(
    {
        "RATE_LIMITED",
        "HTTP_429",
        "TOO_MANY_REQUESTS",
        "UPSTREAM_RATE_LIMITED",
    }
)

_NON_RETRYABLE_PREFIXES: tuple[str, ...] = (
    "INVALID_",
    "VALIDATION_",
    "UNSUPPORTED_",
    "SCHEMA_",
    "CONTRACT_",
)

_NON_RETRYABLE_SUFFIXES: tuple[str, ...] = (
    "_REDIRECT_BLOCKED",
    "_RECONCILIATION_REQUIRED",
    "_HTTP_400",
    "_HTTP_401",
    "_HTTP_403",
    "_HTTP_404",
    "_HTTP_422",
)

_NON_RETRYABLE_EXACT_CODES: frozenset[str] = frozenset(
    {
        "HTTP_400",
        "HTTP_401",
        "HTTP_403",
        "HTTP_404",
        "HTTP_422",
        "NOT_FOUND",
        "ENTITY_NOT_FOUND",
        "OUTAGE_NOT_FOUND",
        "EXTRACTION_SLICE_NOT_FOUND",
        "BATCH_MANIFEST_NOT_FOUND",
        "DUPLICATE_EXTRACTION_JOB",
        "DUPLICATE_EXTRACTION_SLICE",
        "EXTRACTION_SLICE_FOREIGN_KEY_VIOLATION",
        "DUPLICATE_OUTAGE_ID",
        "EMPTY_OUTAGE_BATCH",
        "NAIVE_TIMESTAMP",
        "TEMPORAL_PAYLOAD_TOO_LARGE",
        "TEMPORAL_PAYLOAD_NOT_SERIALIZABLE",
        "BATCH_PAYLOAD_DIGEST_MISMATCH",
        "RESERVED_HEADER_OVERRIDE_BLOCKED",
        "IMMUTABLE_EXTRACTION_JOB_FIELD",
        "INVALID_EXTRACTION_SLICE_TRANSITION",
    }
)


def _format_error_message(err: DomainError) -> str:
    hint = err.remediation_hint.strip()
    if hint:
        return f"{err.message} [Remediation: {hint}]"
    return err.message


def raise_for_domain_error(err: DomainError) -> NoReturn:
    """Translate a connector/repository DomainError into the right Temporal ApplicationError."""
    code = err.code.strip().upper()
    message = _format_error_message(err)
    # Check explicit non-retryable first so permanent 4xx errors with Retry-After are never retried.
    if err.retryable is False:
        raise_temporal_non_retryable_error(code=code, message=message)
    if err.retry_after_seconds is not None:
        raise_temporal_rate_limit_error(
            code=code or "RATE_LIMITED",
            message=message,
            retry_after_seconds=err.retry_after_seconds,
        )
    if code in _RATE_LIMIT_CODES or code.endswith(("_HTTP_429", "_RATE_LIMITED")):
        raise_temporal_rate_limit_error(
            code=code,
            message=message,
            retry_after_seconds=30.0,
        )
    if err.retryable is True:
        raise_temporal_retryable_error(code=code or "ACTIVITY_ERROR", message=message)
    if (
        code in _NON_RETRYABLE_EXACT_CODES
        or code.startswith(_NON_RETRYABLE_PREFIXES)
        or code.endswith(_NON_RETRYABLE_SUFFIXES)
    ):
        raise_temporal_non_retryable_error(code=code, message=message)
    raise_temporal_retryable_error(code=code or "ACTIVITY_ERROR", message=message)
