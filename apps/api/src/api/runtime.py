"""Unified app.state.api_host accessors for apps/api routes."""

from __future__ import annotations

import structlog
from fastapi import HTTPException, Request

from api.ports import ApiRuntime, OpsStorePort
from authz import AuthzReasonCode
from http_api import get_api_host, raise_http_for_domain_error
from seedwork import TransientError

logger = structlog.get_logger(__name__)


def get_api_runtime(request: Request) -> ApiRuntime:
    """Resolve ApiRuntime from unified ``app.state.api_host`` or fail closed with HTTP 503."""
    host = get_api_host(request)
    if not isinstance(host, ApiRuntime):
        logger.error("api_runtime_unexpected_host_type", host_type=type(host).__name__)
        raise HTTPException(
            status_code=503,
            detail={
                "code": AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                "message": "Operations API runtime is not initialized.",
                "remediation_hint": "Verify ApiRuntime dependency wiring on app.state.api_host.",
            },
        )
    return host


def require_ops_store(runtime: ApiRuntime) -> OpsStorePort:
    """Ensure OpsStorePort is attached to ApiRuntime or fail closed with HTTP 503."""
    if runtime.ops_store is None:
        logger.error("ops_store_unconfigured")
        raise_http_for_domain_error(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Operational database store is not configured on ApiRuntime.",
                remediation_hint="Attach SqlAlchemyOpsStore to ApiRuntime at startup.",
            )
        )
    return runtime.ops_store
