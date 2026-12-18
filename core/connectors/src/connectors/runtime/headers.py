"""Case-insensitive outbound header protection, auth precedence, and safe URL/clock helpers."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

from connectors.contracts import BLOCKED_DECLARATIVE_HEADERS
from http_client.response_parsing import validate_endpoint_url_format
from seedwork import DomainError, Result, ValidationError, require_aware_utc

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2e|2f|5c)", re.IGNORECASE)
_PROTECTED_CALLER_HEADERS: frozenset[str] = BLOCKED_DECLARATIVE_HEADERS | frozenset(
    {
        "x-api-key",
        "x-correlation-id",
        "idempotency-key",
        "content-type",
    }
)


def ensure_aware_utc(clock: Callable[[], datetime]) -> datetime:
    """Invoke injected clock and fail closed if it returns a naive datetime."""
    now = clock()
    err = require_aware_utc(now, field_name="clock()")
    if err is not None:
        raise ValueError(err.message)
    return now.astimezone(UTC)


def validate_endpoint_url_result(
    endpoint_url: str, *, field_name: str = "endpoint_url"
) -> Result[str, DomainError]:
    """Validate an HTTP/HTTPS endpoint URL and return ``Result`` instead of raising."""
    try:
        return Result.ok(validate_endpoint_url_format(endpoint_url, field_name=field_name))
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=str(exc),
                remediation_hint="Configure a valid absolute HTTP or HTTPS endpoint URL.",
            )
        )


def merge_outbound_headers(
    *,
    base_headers: Mapping[str, str],
    auth_headers: Mapping[str, str] | None = None,
    untrusted_headers: Mapping[str, str] | None = None,
    extra_reserved_names: frozenset[str] = frozenset(),
) -> Result[dict[str, str], DomainError]:
    """Merge outbound headers with strict case-insensitive protection and auth precedence.

    Untrusted headers (caller ``extra_headers`` or manifest headers) are rejected if they
    contain control characters or collide case-insensitively with reserved/auth headers.
    ``auth_headers`` and ``base_headers`` always win on the wire with zero duplicate-case smuggling.
    """
    resolved_auth = auth_headers or {}
    auth_lower = {k.strip().lower() for k in resolved_auth if k.strip()}
    blocked_lower = (
        _PROTECTED_CALLER_HEADERS | {n.lower() for n in extra_reserved_names} | auth_lower
    )

    by_lower: dict[str, tuple[str, str]] = {}
    if untrusted_headers:
        for raw_k, raw_v in untrusted_headers.items():
            if (
                _CONTROL_CHAR_RE.search(raw_k) is not None
                or _CONTROL_CHAR_RE.search(raw_v) is not None
            ):
                return Result.fail(
                    ValidationError(
                        code="INVALID_HEADER_CHARACTERS",
                        message=f"Header '{raw_k.strip()}' contains forbidden control characters.",
                        remediation_hint="Strip CR/LF and NUL bytes from outbound headers.",
                    )
                )
            clean_k = raw_k.strip()
            if not clean_k:
                return Result.fail(
                    ValidationError(
                        code="INVALID_HEADER_NAME",
                        message="Header name must be non-empty.",
                        remediation_hint="Remove blank header keys from extra_headers.",
                    )
                )
            low = clean_k.lower()
            if low in blocked_lower:
                return Result.fail(
                    ValidationError(
                        code="RESERVED_HEADER_OVERRIDE_BLOCKED",
                        message=(
                            f"Caller header '{clean_k}' cannot override reserved or "
                            "connection-managed authentication headers."
                        ),
                        remediation_hint="Remove auth and transport headers from extra_headers.",
                    )
                )
            by_lower[low] = (clean_k, raw_v)

    for k, v in base_headers.items():
        by_lower[k.strip().lower()] = (k.strip(), v)
    for k, v in resolved_auth.items():
        clean_k = k.strip()
        if clean_k:
            by_lower[clean_k.lower()] = (clean_k, v)

    return Result.ok({orig_k: val for orig_k, val in by_lower.values()})


def resolve_relative_endpoint(base_url: str, path: str | None) -> Result[str, DomainError]:
    """Join a validated base URL and an optional relative path with strict traversal guards."""
    clean_base = base_url.rstrip("/")
    if path is None or not path.strip():
        return Result.ok(clean_base)
    clean_path = path.strip()
    if (
        clean_path.startswith("//")
        or "://" in clean_path
        or "\\" in clean_path
        or "?" in clean_path
        or "#" in clean_path
        or ".." in clean_path.split("/")
        or _CONTROL_CHAR_RE.search(clean_path) is not None
        or _ENCODED_TRAVERSAL_RE.search(clean_path) is not None
    ):
        return Result.fail(
            ValidationError(
                code="INVALID_CONNECTOR_PATH",
                message=f"Relative endpoint path '{clean_path}' is invalid.",
                remediation_hint=(
                    "Provide a relative URL path without scheme, query, fragment, control chars, or '..'."
                ),
            )
        )
    if not clean_path.startswith("/"):
        clean_path = f"/{clean_path}"
    return Result.ok(f"{clean_base}{clean_path}")


__all__ = [
    "ensure_aware_utc",
    "merge_outbound_headers",
    "resolve_relative_endpoint",
    "validate_endpoint_url_result",
]
