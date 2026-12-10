"""HTTP retry policy, transient fault classification, and RFC-9110 Retry-After parser."""

from __future__ import annotations

import email.utils
import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx

IDEMPOTENT_HTTP_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})
DEFAULT_TRANSIENT_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
PRE_SEND_NETWORK_EXCEPTIONS = (
    httpx.ConnectTimeout,
    httpx.ConnectError,
    httpx.PoolTimeout,
)
TRANSIENT_NETWORK_EXCEPTIONS = (
    httpx.ConnectTimeout,
    httpx.ConnectError,
    httpx.ReadTimeout,
    httpx.WriteTimeout,
    httpx.PoolTimeout,
    httpx.NetworkError,
    OSError,
)


@dataclass(frozen=True)
class HttpRetryPolicy:
    """Immutable retry and bounded inline 429/503 Retry-After wait policy."""

    max_retries: int = 3
    base_backoff_seconds: float = 0.5
    max_wait_seconds: float = 60.0
    max_inline_wait_seconds: float = 5.0
    jitter_ratio: float = 0.2
    transient_status_codes: frozenset[int] = DEFAULT_TRANSIENT_STATUS_CODES

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if not math.isfinite(self.base_backoff_seconds) or self.base_backoff_seconds < 0.0:
            raise ValueError("base_backoff_seconds must be finite and >= 0")
        if not math.isfinite(self.max_wait_seconds) or self.max_wait_seconds <= 0.0:
            raise ValueError("max_wait_seconds must be finite and > 0")
        if not math.isfinite(self.max_inline_wait_seconds) or self.max_inline_wait_seconds <= 0.0:
            raise ValueError("max_inline_wait_seconds must be finite and > 0")
        if (
            not math.isfinite(self.jitter_ratio)
            or self.jitter_ratio < 0.0
            or self.jitter_ratio > 1.0
        ):
            raise ValueError("jitter_ratio must be finite and in [0.0, 1.0]")


def parse_retry_after_seconds(
    header_value: str | None,
    *,
    now_utc: datetime | None = None,
    max_wait_seconds: float = 60.0,
) -> float | None:
    """Parse RFC-9110 ``Retry-After`` header (integer seconds or HTTP-date) clamped to ceiling."""
    if not header_value or not header_value.strip():
        return None
    raw = header_value.strip()
    try:
        seconds = float(raw)
        if math.isfinite(seconds) and seconds >= 0.0:
            return min(seconds, max_wait_seconds)
    except ValueError:
        pass
    try:
        parsed_dt = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if parsed_dt.tzinfo is None:
        parsed_dt = parsed_dt.replace(tzinfo=UTC)
    ref_now = now_utc or datetime.now(UTC)
    delta = (parsed_dt.astimezone(UTC) - ref_now.astimezone(UTC)).total_seconds()
    return min(max(delta, 0.0), max_wait_seconds)


_EPOCH_TIMESTAMP_THRESHOLD_SECONDS = 1_000_000_000.0


def _lookup_header_ci(headers: Mapping[str, str], target_name: str) -> str | None:
    target_lower = target_name.lower()
    for key, val in headers.items():
        if key.lower() == target_lower and val.strip():
            return val.strip()
    return None


def parse_rate_limit_headers(
    headers: Mapping[str, str] | None,
    *,
    now_utc: datetime | None = None,
    max_wait_seconds: float = 3600.0,
) -> float | None:
    """Parse ``Retry-After``, ``X-RateLimit-Reset``, or ``RateLimit-Reset`` into wait seconds.

    Priority order (case-insensitive):
    1. ``Retry-After`` (non-negative delta-seconds or RFC-9110 HTTP-date).
    2. ``X-RateLimit-Reset`` or ``RateLimit-Reset`` (delta-seconds or UTC Unix epoch seconds).
    """
    if not headers:
        return None
    retry_after_raw = _lookup_header_ci(headers, "retry-after")
    if retry_after_raw is not None:
        parsed_ra = parse_retry_after_seconds(
            retry_after_raw,
            now_utc=now_utc,
            max_wait_seconds=max_wait_seconds,
        )
        if parsed_ra is not None:
            return parsed_ra

    for header_name in ("x-ratelimit-reset", "ratelimit-reset"):
        reset_raw = _lookup_header_ci(headers, header_name)
        if reset_raw is None:
            continue
        try:
            numeric = float(reset_raw)
        except ValueError:
            continue
        if not math.isfinite(numeric) or numeric < 0.0:
            continue
        if numeric >= _EPOCH_TIMESTAMP_THRESHOLD_SECONDS:
            ref_now = (now_utc or datetime.now(UTC)).astimezone(UTC).timestamp()
            delta = max(numeric - ref_now, 0.0)
            return min(delta, max_wait_seconds)
        return min(numeric, max_wait_seconds)

    return None


__all__ = [
    "DEFAULT_TRANSIENT_STATUS_CODES",
    "IDEMPOTENT_HTTP_METHODS",
    "PRE_SEND_NETWORK_EXCEPTIONS",
    "TRANSIENT_NETWORK_EXCEPTIONS",
    "HttpRetryPolicy",
    "parse_rate_limit_headers",
    "parse_retry_after_seconds",
]
