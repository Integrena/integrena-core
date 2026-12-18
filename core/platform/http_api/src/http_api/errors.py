"""HTTP error translation mapping typed DomainError categories to FastAPI HTTPException."""

from __future__ import annotations

import math
from collections.abc import Mapping
from types import MappingProxyType
from typing import NoReturn

import structlog
from fastapi import HTTPException

from http_api.host import ApiHostServices
from http_api.ports import PlatformOpsStorePort
from security import scrub_string_value
from seedwork import DomainError, ErrorCategory, TransientError

logger = structlog.get_logger(__name__)

_CATEGORY_TO_HTTP_STATUS: Mapping[ErrorCategory, int] = MappingProxyType(
    {
        ErrorCategory.VALIDATION: 422,
        ErrorCategory.NOT_FOUND: 404,
        ErrorCategory.CONFLICT: 409,
        ErrorCategory.AUTHENTICATION: 401,
        ErrorCategory.AUTHORIZATION: 403,
        ErrorCategory.PAYLOAD_TOO_LARGE: 413,
        ErrorCategory.RATE_LIMITED: 429,
        ErrorCategory.TRANSIENT: 503,
        ErrorCategory.UPSTREAM_FAILURE: 502,
        ErrorCategory.INTERNAL: 500,
    }
)


def raise_http_for_domain_error(err: DomainError) -> NoReturn:
    """Translate a typed DomainError into an RFC-style FastAPI HTTPException in O(1)."""
    status_code = _CATEGORY_TO_HTTP_STATUS[err.category]
    headers: dict[str, str] = {}
    if status_code == 401:
        headers["WWW-Authenticate"] = "Bearer"
    if err.retry_after_seconds is not None:
        headers["Retry-After"] = str(max(1, math.ceil(err.retry_after_seconds)))

    if status_code >= 500:
        logger.error(
            "api_domain_server_error",
            error_code=err.code,
            error_category=err.category.value,
            status_code=status_code,
            retryable=err.retryable,
            message=scrub_string_value(err.message),
        )

    if status_code == 500:
        client_message = "An internal server error occurred."
        client_hint = "Inspect Operations API structured logs or contact platform support."
    else:
        client_message = scrub_string_value(err.message)
        client_hint = scrub_string_value(err.remediation_hint)

    raise HTTPException(
        status_code=status_code,
        detail={
            "code": err.code,
            "message": client_message,
            "remediation_hint": client_hint,
        },
        headers=headers or None,
    )


def require_platform_ops_store(host: ApiHostServices) -> PlatformOpsStorePort:
    """Ensure PlatformOpsStorePort is attached to ApiHostServices or fail closed with HTTP 503."""
    if host.platform_ops_store is None:
        logger.error("platform_ops_store_unconfigured")
        raise_http_for_domain_error(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Operational database store is not configured on ApiHostServices.",
                remediation_hint="Attach PlatformOpsStorePort to app.state.api_host at startup.",
            )
        )
    return host.platform_ops_store
