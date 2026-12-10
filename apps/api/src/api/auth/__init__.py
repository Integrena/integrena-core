"""Fail-closed OIDC + 4-Layer Local PDP FastAPI authentication and capability guards."""

from api.auth.dependencies import (
    LocalPdpAuthzRuntime,
    RequireCapability,
    extract_bearer_token,
    get_api_runtime,
    resolve_client_ip,
)

__all__ = [
    "LocalPdpAuthzRuntime",
    "RequireCapability",
    "extract_bearer_token",
    "get_api_runtime",
    "resolve_client_ip",
]
