"""HTTP error translation mapping pure DomainError codes to structured HTTPException responses."""

from __future__ import annotations

from typing import NoReturn

import structlog
from fastapi import HTTPException

from api.ports import ApiRuntime, OpsStorePort
from canonical import DomainError

logger = structlog.get_logger(__name__)


def raise_http_for_domain_error(err: DomainError) -> NoReturn:
    """Translate a pure DomainError into an RFC-style structured FastAPI HTTPException."""
    code = err.code.strip().upper()
    if code.endswith("_NOT_FOUND") or code == "NOT_FOUND":
        status_code = 404
    elif code == "PAYLOAD_TOO_LARGE" or code.endswith("_TOO_LARGE"):
        status_code = 413
    elif code in {
        "INVALID_WEBHOOK_SIGNATURE",
        "WEBHOOK_SIGNATURE_MISMATCH",
        "WEBHOOK_TIMESTAMP_OUT_OF_WINDOW",
        "INVALID_WEBHOOK_TIMESTAMP",
    }:
        status_code = 401
    elif code.endswith("_UNAVAILABLE") or code == "CIRCUIT_BREAKER_OPEN" or err.retryable:
        status_code = 503
    elif (
        code.startswith(("DUPLICATE_", "CONFLICT"))
        or code.endswith(("_CONFLICT", "_ALREADY_DELIVERED", "_NOT_REPLAYABLE", "_EXISTS"))
        or code == "REPLAY_PREVIOUSLY_FAILED"
    ):
        status_code = 409
    elif code.startswith(("INVALID_", "VALIDATION_", "UNSUPPORTED_", "MISSING_")) or code in {
        "NO_QUARANTINE_ARTIFACT",
        "WEBHOOK_NOT_ENABLED",
        "WEBHOOK_SECRET_NOT_CONFIGURED",
        "WEBHOOK_SECRET_MISSING",
        "SSRF_BLOCKED",
    }:
        status_code = 422
    elif code.endswith(("_READ_ERROR", "_FAILED", "_ERROR")) or code in {
        "PARQUET_BOMB_DETECTED",
        "MALFORMED_PARQUET",
        "DECOMPRESSION_BOMB_DETECTED",
        "DECOMPRESSION_LIMIT_EXCEEDED",
    }:
        status_code = 502
    else:
        status_code = 400

    if status_code >= 500:
        logger.error(
            "api_domain_server_error",
            error_code=err.code,
            status_code=status_code,
            retryable=err.retryable,
            message=err.message,
        )
    raise HTTPException(
        status_code=status_code,
        detail={
            "code": err.code,
            "message": err.message,
            "remediation_hint": err.remediation_hint,
        },
    )


def require_ops_store(runtime: ApiRuntime) -> OpsStorePort:
    """Ensure OpsStorePort is attached to ApiRuntime or fail closed with HTTP 503."""
    if runtime.ops_store is None:
        logger.error("ops_store_unconfigured")
        raise HTTPException(
            status_code=503,
            detail={
                "code": "OPS_STORE_UNAVAILABLE",
                "message": "Operational database store is not configured on ApiRuntime.",
                "remediation_hint": "Attach SqlAlchemyOpsStore to ApiRuntime at startup.",
            },
        )
    return runtime.ops_store
