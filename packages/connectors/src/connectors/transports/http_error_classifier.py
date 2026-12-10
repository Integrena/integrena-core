"""Pure, zero-I/O outbound HTTP error classification, typed frozen errors, and status registry."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from connectors.transports.http_retry import (
    parse_rate_limit_headers,
    parse_retry_after_seconds,
)
from seedwork import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DomainError,
    RateLimitedError,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)

DEFAULT_RATE_LIMIT_FALLBACK_SECONDS = 30.0
DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS = 3600.0


class OutboundFailureCategory(StrEnum):
    """Canonical outbound HTTP failure taxonomy shared across all connectors."""

    RATE_LIMITED = "RATE_LIMITED"
    AUTH_EXPIRED = "AUTH_EXPIRED"
    AUTH_FORBIDDEN = "AUTH_FORBIDDEN"
    TRANSIENT = "TRANSIENT"
    VALIDATION_ERROR = "VALIDATION_ERROR"
    CONFLICT = "CONFLICT"
    CONFLICT_IDEMPOTENT = "CONFLICT_IDEMPOTENT"
    TERMINAL = "TERMINAL"


class ConflictStrategy(StrEnum):
    """Handling policy for HTTP 409 Conflict responses on idempotent outbound writes."""

    FAIL = "FAIL"
    IDEMPOTENT_SUCCESS = "IDEMPOTENT_SUCCESS"


@dataclass(frozen=True)
class HttpFailureClassification:
    """Structured classification of a non-2xx outbound HTTP response."""

    category: OutboundFailureCategory
    status_code: int
    retryable: bool
    retry_after_seconds: float | None
    is_idempotent_success: bool
    error_code: str
    remediation_hint: str


@dataclass(frozen=True, kw_only=True)
class HttpAuthExpiredError(AuthenticationError):
    """HTTP 401 authentication failure eligible for OAuth2 single-replay refresh."""

    code: str = "HTTP_401"
    status_code: int = 401
    target_url: str = ""


@dataclass(frozen=True, kw_only=True)
class HttpAuthForbiddenError(AuthorizationError):
    """HTTP 403 terminal authorization failure (never triggers OAuth2 token refresh)."""

    code: str = "HTTP_403"
    status_code: int = 403
    target_url: str = ""


@dataclass(frozen=True, kw_only=True)
class HttpRateLimitedError(RateLimitedError):
    """HTTP 429 rate-limit failure carrying parsed upstream retry delay."""

    code: str = "HTTP_429"
    status_code: int = 429
    target_url: str = ""


@dataclass(frozen=True, kw_only=True)
class HttpTransientError(TransientError):
    """HTTP 408 / 5xx transient server failure eligible for retry."""

    status_code: int
    target_url: str = ""


@dataclass(frozen=True, kw_only=True)
class HttpValidationError(ValidationError):
    """HTTP 400 / 422 terminal request payload or schema validation failure."""

    status_code: int
    target_url: str = ""


@dataclass(frozen=True, kw_only=True)
class HttpConflictError(ConflictError):
    """HTTP 409 terminal conflict failure when ConflictStrategy.FAIL is active."""

    code: str = "HTTP_409"
    status_code: int = 409
    target_url: str = ""


@dataclass(frozen=True, kw_only=True)
class HttpUpstreamError(UpstreamFailureError):
    """Other non-2xx terminal HTTP response from an external system."""

    status_code: int
    target_url: str = ""


@dataclass(frozen=True, kw_only=True)
class InvalidResponsePayloadError(UpstreamFailureError):
    """Terminal failure when a 2xx HTTP response body is malformed or violates expected schema."""

    target_url: str = ""


_StatusClassifier = Callable[
    [int, Mapping[str, str] | None, ConflictStrategy, datetime | None, float],
    HttpFailureClassification,
]


def _classify_401(
    status_code: int,
    _headers: Mapping[str, str] | None,
    _conflict_strategy: ConflictStrategy,
    _now_utc: datetime | None,
    _max_wait: float,
) -> HttpFailureClassification:
    return HttpFailureClassification(
        category=OutboundFailureCategory.AUTH_EXPIRED,
        status_code=status_code,
        retryable=False,
        retry_after_seconds=None,
        is_idempotent_success=False,
        error_code="HTTP_401",
        remediation_hint="Verify connection authentication credentials, OAuth2 token, or mTLS certificate.",
    )


def _classify_403(
    status_code: int,
    _headers: Mapping[str, str] | None,
    _conflict_strategy: ConflictStrategy,
    _now_utc: datetime | None,
    _max_wait: float,
) -> HttpFailureClassification:
    return HttpFailureClassification(
        category=OutboundFailureCategory.AUTH_FORBIDDEN,
        status_code=status_code,
        retryable=False,
        retry_after_seconds=None,
        is_idempotent_success=False,
        error_code="HTTP_403",
        remediation_hint="Verify OAuth2 scopes, RBAC permissions, or IP allowlist on the target endpoint.",
    )


def _classify_409(
    status_code: int,
    _headers: Mapping[str, str] | None,
    conflict_strategy: ConflictStrategy,
    _now_utc: datetime | None,
    _max_wait: float,
) -> HttpFailureClassification:
    if conflict_strategy is ConflictStrategy.IDEMPOTENT_SUCCESS:
        return HttpFailureClassification(
            category=OutboundFailureCategory.CONFLICT_IDEMPOTENT,
            status_code=status_code,
            retryable=False,
            retry_after_seconds=None,
            is_idempotent_success=True,
            error_code="HTTP_409_IDEMPOTENT_CONFLICT",
            remediation_hint="Resource already exists at destination (treated as idempotent OK).",
        )
    return HttpFailureClassification(
        category=OutboundFailureCategory.CONFLICT,
        status_code=status_code,
        retryable=False,
        retry_after_seconds=None,
        is_idempotent_success=False,
        error_code="HTTP_409",
        remediation_hint="Inspect resource conflict or enable ConflictStrategy.IDEMPOTENT_SUCCESS.",
    )


def _classify_429(
    status_code: int,
    headers: Mapping[str, str] | None,
    _conflict_strategy: ConflictStrategy,
    now_utc: datetime | None,
    max_wait: float,
) -> HttpFailureClassification:
    retry_after = parse_rate_limit_headers(
        headers,
        now_utc=now_utc,
        max_wait_seconds=max_wait,
    )
    return HttpFailureClassification(
        category=OutboundFailureCategory.RATE_LIMITED,
        status_code=status_code,
        retryable=True,
        retry_after_seconds=(
            retry_after if retry_after is not None else DEFAULT_RATE_LIMIT_FALLBACK_SECONDS
        ),
        is_idempotent_success=False,
        error_code="HTTP_429",
        remediation_hint=(
            "Respect upstream Retry-After / X-RateLimit-Reset headers or tune the "
            "connection's egress.<slug> max_rps ceiling."
        ),
    )


def _lookup_retry_after_header(headers: Mapping[str, str] | None) -> str | None:
    if not headers:
        return None
    for key, val in headers.items():
        if key.lower() == "retry-after" and val.strip():
            return val.strip()
    return None


def _classify_transient(
    status_code: int,
    headers: Mapping[str, str] | None,
    _conflict_strategy: ConflictStrategy,
    now_utc: datetime | None,
    max_wait: float,
) -> HttpFailureClassification:
    retry_after = (
        parse_retry_after_seconds(
            _lookup_retry_after_header(headers),
            now_utc=now_utc,
            max_wait_seconds=max_wait,
        )
        if status_code == 503
        else None
    )
    return HttpFailureClassification(
        category=OutboundFailureCategory.TRANSIENT,
        status_code=status_code,
        retryable=True,
        retry_after_seconds=retry_after,
        is_idempotent_success=False,
        error_code=f"HTTP_{status_code}",
        remediation_hint="Transient downstream server error; Temporal retry will re-attempt safely.",
    )


def _classify_validation(
    status_code: int,
    _headers: Mapping[str, str] | None,
    _conflict_strategy: ConflictStrategy,
    _now_utc: datetime | None,
    _max_wait: float,
) -> HttpFailureClassification:
    return HttpFailureClassification(
        category=OutboundFailureCategory.VALIDATION_ERROR,
        status_code=status_code,
        retryable=False,
        retry_after_seconds=None,
        is_idempotent_success=False,
        error_code=f"HTTP_{status_code}",
        remediation_hint="Inspect request payload schema and field constraints before replaying.",
    )


def _classify_terminal(status_code: int) -> HttpFailureClassification:
    return HttpFailureClassification(
        category=OutboundFailureCategory.TERMINAL,
        status_code=status_code,
        retryable=False,
        retry_after_seconds=None,
        is_idempotent_success=False,
        error_code=f"HTTP_{status_code}",
        remediation_hint="Verify target endpoint URL, HTTP method, and connection configuration.",
    )


_STATUS_CLASSIFIER_REGISTRY: Mapping[int, _StatusClassifier] = {
    400: _classify_validation,
    401: _classify_401,
    403: _classify_403,
    408: _classify_transient,
    409: _classify_409,
    422: _classify_validation,
    429: _classify_429,
    500: _classify_transient,
    502: _classify_transient,
    503: _classify_transient,
    504: _classify_transient,
}


def classify_http_status(
    status_code: int,
    *,
    headers: Mapping[str, str] | None = None,
    conflict_strategy: ConflictStrategy = ConflictStrategy.FAIL,
    now_utc: datetime | None = None,
    max_wait_seconds: float = DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS,
) -> HttpFailureClassification | None:
    """Classify an HTTP status code via registry lookup; returns ``None`` for 2xx responses."""
    if 200 <= status_code < 300:
        return None
    handler = _STATUS_CLASSIFIER_REGISTRY.get(status_code)
    if handler is not None:
        return handler(status_code, headers, conflict_strategy, now_utc, max_wait_seconds)
    if status_code >= 500:
        return _classify_transient(
            status_code, headers, conflict_strategy, now_utc, max_wait_seconds
        )
    return _classify_terminal(status_code)


_ErrorFactory = Callable[
    [HttpFailureClassification, str, str, str | None, str | None, str | None, float | None],
    DomainError,
]


def _default_message(
    classification: HttpFailureClassification, operation: str, target_url: str
) -> str:
    return (
        f"{operation} against '{target_url}' failed with HTTP "
        f"{classification.status_code} ({classification.category.value})."
    )


def _build_auth_expired(
    classification: HttpFailureClassification,
    operation: str,
    target_url: str,
    code_override: str | None,
    message_override: str | None,
    remediation_hint_override: str | None,
    _retry_after_override: float | None,
) -> DomainError:
    return HttpAuthExpiredError(
        code=code_override or classification.error_code,
        message=message_override or _default_message(classification, operation, target_url),
        remediation_hint=remediation_hint_override or classification.remediation_hint,
        status_code=classification.status_code,
        target_url=target_url,
    )


def _build_auth_forbidden(
    classification: HttpFailureClassification,
    operation: str,
    target_url: str,
    code_override: str | None,
    message_override: str | None,
    remediation_hint_override: str | None,
    _retry_after_override: float | None,
) -> DomainError:
    return HttpAuthForbiddenError(
        code=code_override or classification.error_code,
        message=message_override or _default_message(classification, operation, target_url),
        remediation_hint=remediation_hint_override or classification.remediation_hint,
        status_code=classification.status_code,
        target_url=target_url,
    )


def _build_rate_limited(
    classification: HttpFailureClassification,
    operation: str,
    target_url: str,
    code_override: str | None,
    message_override: str | None,
    remediation_hint_override: str | None,
    retry_after_override: float | None,
) -> DomainError:
    delay = (
        retry_after_override
        if retry_after_override is not None
        else (
            classification.retry_after_seconds
            if classification.retry_after_seconds is not None
            else DEFAULT_RATE_LIMIT_FALLBACK_SECONDS
        )
    )
    return HttpRateLimitedError(
        code=code_override or classification.error_code,
        message=message_override or _default_message(classification, operation, target_url),
        remediation_hint=remediation_hint_override or classification.remediation_hint,
        retry_after_seconds=delay,
        status_code=classification.status_code,
        target_url=target_url,
    )


def _build_transient(
    classification: HttpFailureClassification,
    operation: str,
    target_url: str,
    code_override: str | None,
    message_override: str | None,
    remediation_hint_override: str | None,
    retry_after_override: float | None,
) -> DomainError:
    delay = (
        retry_after_override
        if retry_after_override is not None
        else classification.retry_after_seconds
    )
    return HttpTransientError(
        code=code_override or classification.error_code,
        message=message_override or _default_message(classification, operation, target_url),
        remediation_hint=remediation_hint_override or classification.remediation_hint,
        retry_after_seconds=delay,
        status_code=classification.status_code,
        target_url=target_url,
    )


def _build_validation(
    classification: HttpFailureClassification,
    operation: str,
    target_url: str,
    code_override: str | None,
    message_override: str | None,
    remediation_hint_override: str | None,
    _retry_after_override: float | None,
) -> DomainError:
    return HttpValidationError(
        code=code_override or classification.error_code,
        message=message_override or _default_message(classification, operation, target_url),
        remediation_hint=remediation_hint_override or classification.remediation_hint,
        status_code=classification.status_code,
        target_url=target_url,
    )


def _build_conflict(
    classification: HttpFailureClassification,
    operation: str,
    target_url: str,
    code_override: str | None,
    message_override: str | None,
    remediation_hint_override: str | None,
    _retry_after_override: float | None,
) -> DomainError:
    return HttpConflictError(
        code=code_override or classification.error_code,
        message=message_override or _default_message(classification, operation, target_url),
        remediation_hint=remediation_hint_override or classification.remediation_hint,
        status_code=classification.status_code,
        target_url=target_url,
    )


def _build_upstream(
    classification: HttpFailureClassification,
    operation: str,
    target_url: str,
    code_override: str | None,
    message_override: str | None,
    remediation_hint_override: str | None,
    _retry_after_override: float | None,
) -> DomainError:
    return HttpUpstreamError(
        code=code_override or classification.error_code,
        message=message_override or _default_message(classification, operation, target_url),
        remediation_hint=remediation_hint_override or classification.remediation_hint,
        status_code=classification.status_code,
        target_url=target_url,
    )


_CATEGORY_ERROR_BUILDERS: Mapping[OutboundFailureCategory, _ErrorFactory] = {
    OutboundFailureCategory.AUTH_EXPIRED: _build_auth_expired,
    OutboundFailureCategory.AUTH_FORBIDDEN: _build_auth_forbidden,
    OutboundFailureCategory.RATE_LIMITED: _build_rate_limited,
    OutboundFailureCategory.TRANSIENT: _build_transient,
    OutboundFailureCategory.VALIDATION_ERROR: _build_validation,
    OutboundFailureCategory.CONFLICT: _build_conflict,
    OutboundFailureCategory.TERMINAL: _build_upstream,
}


def to_domain_error(
    classification: HttpFailureClassification,
    *,
    operation: str,
    target_url: str,
    code_override: str | None = None,
    message_override: str | None = None,
    remediation_hint_override: str | None = None,
    retry_after_override: float | None = None,
) -> DomainError:
    """Convert an ``HttpFailureClassification`` into its exact concrete frozen ``DomainError`` subclass."""
    if (
        classification.is_idempotent_success
        or classification.category is OutboundFailureCategory.CONFLICT_IDEMPOTENT
    ):
        raise ValueError(
            "Cannot convert an idempotent-success HTTP classification into a DomainError."
        )
    builder = _CATEGORY_ERROR_BUILDERS[classification.category]
    return builder(
        classification,
        operation,
        target_url,
        code_override,
        message_override,
        remediation_hint_override,
        retry_after_override,
    )


def build_http_domain_error(
    status_code: int,
    *,
    operation: str,
    target_url: str,
    headers: Mapping[str, str] | None = None,
    conflict_strategy: ConflictStrategy = ConflictStrategy.FAIL,
    now_utc: datetime | None = None,
    max_wait_seconds: float = DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS,
) -> DomainError | None:
    """Classify an HTTP status code and construct its typed ``DomainError`` (``None`` on 2xx or idempotent 409)."""
    classification = classify_http_status(
        status_code,
        headers=headers,
        conflict_strategy=conflict_strategy,
        now_utc=now_utc,
        max_wait_seconds=max_wait_seconds,
    )
    if classification is None or classification.is_idempotent_success:
        return None
    return to_domain_error(classification, operation=operation, target_url=target_url)


__all__ = [
    "DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS",
    "DEFAULT_RATE_LIMIT_FALLBACK_SECONDS",
    "ConflictStrategy",
    "HttpAuthExpiredError",
    "HttpAuthForbiddenError",
    "HttpConflictError",
    "HttpFailureClassification",
    "HttpRateLimitedError",
    "HttpTransientError",
    "HttpUpstreamError",
    "HttpValidationError",
    "InvalidResponsePayloadError",
    "OutboundFailureCategory",
    "build_http_domain_error",
    "classify_http_status",
    "to_domain_error",
]
