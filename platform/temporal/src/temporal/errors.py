"""Domain-agnostic Temporal error mapping (429 Retry-After -> next_retry_delay, non-retryable)."""

from __future__ import annotations

import math
from datetime import timedelta
from typing import NoReturn

from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

from security import scrub_string_value
from seedwork import DomainErrorProtocol, ErrorCategory

DEFAULT_MAX_RATE_LIMIT_DELAY_SECONDS = 3600.0
MAX_SUPPORTED_TEMPORAL_DELAY_SECONDS = 86_400.0 * 365.0


def raise_temporal_rate_limit_error(
    *,
    code: str,
    message: str,
    retry_after_seconds: float,
    max_delay_seconds: float = DEFAULT_MAX_RATE_LIMIT_DELAY_SECONDS,
) -> NoReturn:
    """Raise a retryable Temporal ApplicationError honoring upstream HTTP 429 Retry-After."""
    if (
        isinstance(max_delay_seconds, bool)
        or not math.isfinite(max_delay_seconds)
        or max_delay_seconds < 0.1
        or max_delay_seconds > MAX_SUPPORTED_TEMPORAL_DELAY_SECONDS
    ):
        raise ValueError(
            "max_delay_seconds must be finite and between 0.1 and "
            f"{MAX_SUPPORTED_TEMPORAL_DELAY_SECONDS}"
        )
    if isinstance(retry_after_seconds, bool) or math.isnan(retry_after_seconds):
        clamped = min(1.0, max_delay_seconds)
    elif math.isinf(retry_after_seconds):
        clamped = max_delay_seconds if retry_after_seconds > 0.0 else min(1.0, max_delay_seconds)
    elif retry_after_seconds < 0.0:
        clamped = min(1.0, max_delay_seconds)
    else:
        clamped = min(max(retry_after_seconds, 0.1), max_delay_seconds)
    raise ApplicationError(
        scrub_string_value(message),
        type=code.strip() or "RATE_LIMITED",
        non_retryable=False,
        next_retry_delay=timedelta(seconds=clamped),
    )


def raise_temporal_retryable_error(*, code: str, message: str) -> NoReturn:
    """Raise a retryable Temporal ApplicationError with scrubbed message."""
    raise ApplicationError(
        scrub_string_value(message),
        type=code.strip() or "RETRYABLE_ACTIVITY_ERROR",
        non_retryable=False,
    )


def raise_temporal_non_retryable_error(*, code: str, message: str) -> NoReturn:
    """Raise a terminal non-retryable Temporal ApplicationError (e.g. 4xx validation or contract error)."""
    raise ApplicationError(
        scrub_string_value(message),
        type=code.strip() or "NON_RETRYABLE_ACTIVITY_ERROR",
        non_retryable=True,
    )


def raise_temporal_for_domain_error(
    err: DomainErrorProtocol,
    *,
    max_delay_seconds: float = DEFAULT_MAX_RATE_LIMIT_DELAY_SECONDS,
) -> NoReturn:
    """Translate any platform DomainErrorProtocol into the exact Temporal ApplicationError."""
    hint = err.remediation_hint.strip()
    formatted_msg = f"{err.message} [Remediation: {hint}]" if hint else err.message
    if err.retryable and (
        err.retry_after_seconds is not None or err.category is ErrorCategory.RATE_LIMITED
    ):
        raise_temporal_rate_limit_error(
            code=err.code,
            message=formatted_msg,
            retry_after_seconds=(
                err.retry_after_seconds if err.retry_after_seconds is not None else 1.0
            ),
            max_delay_seconds=max_delay_seconds,
        )
    if err.retryable:
        raise_temporal_retryable_error(code=err.code, message=formatted_msg)
    raise_temporal_non_retryable_error(code=err.code, message=formatted_msg)


def build_activity_retry_policy(
    *,
    initial_interval_seconds: float = 2.0,
    backoff_coefficient: float = 2.0,
    maximum_interval_seconds: float = 120.0,
    maximum_attempts: int = 5,
    non_retryable_error_types: tuple[str, ...] = (),
) -> RetryPolicy:
    """Construct a strictly validated Temporal activity RetryPolicy."""
    if (
        isinstance(initial_interval_seconds, bool)
        or not math.isfinite(initial_interval_seconds)
        or initial_interval_seconds <= 0.0
        or initial_interval_seconds > MAX_SUPPORTED_TEMPORAL_DELAY_SECONDS
    ):
        raise ValueError(
            "initial_interval_seconds must be finite, > 0, and <= "
            f"{MAX_SUPPORTED_TEMPORAL_DELAY_SECONDS}"
        )
    if (
        isinstance(maximum_interval_seconds, bool)
        or not math.isfinite(maximum_interval_seconds)
        or maximum_interval_seconds < initial_interval_seconds
        or maximum_interval_seconds > MAX_SUPPORTED_TEMPORAL_DELAY_SECONDS
    ):
        raise ValueError(
            "maximum_interval_seconds must be finite, >= initial_interval_seconds, and <= "
            f"{MAX_SUPPORTED_TEMPORAL_DELAY_SECONDS}"
        )
    if (
        isinstance(backoff_coefficient, bool)
        or not math.isfinite(backoff_coefficient)
        or backoff_coefficient < 1.0
    ):
        raise ValueError("backoff_coefficient must be finite and >= 1.0")
    if isinstance(maximum_attempts, bool) or maximum_attempts < 0:
        raise ValueError("maximum_attempts must be a non-negative integer (0 = unlimited)")
    cleaned_non_retryable: list[str] = []
    for err_type in non_retryable_error_types:
        cleaned = err_type.strip()
        if not cleaned:
            raise ValueError("non_retryable_error_types entries must be non-empty")
        cleaned_non_retryable.append(cleaned)
    return RetryPolicy(
        initial_interval=timedelta(seconds=initial_interval_seconds),
        backoff_coefficient=backoff_coefficient,
        maximum_interval=timedelta(seconds=maximum_interval_seconds),
        maximum_attempts=maximum_attempts,
        non_retryable_error_types=cleaned_non_retryable if cleaned_non_retryable else None,
    )
