"""Fail-closed OIDC + 4-Layer Local PDP FastAPI authentication and capability guards."""

from api.auth.dependencies import (
    LocalPdpAuthzRuntime,
    RequireCapability,
    extract_bearer_token,
    get_api_runtime,
    http_status_for_authz_error,
    resolve_client_ip,
)

__all__ = [
    "LocalPdpAuthzRuntime",
    "RequireCapability",
    "extract_bearer_token",
    "get_api_runtime",
    "http_status_for_authz_error",
    "resolve_client_ip",
]
