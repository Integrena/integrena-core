"""Single unified FastAPI host container (app.state.api_host) and typed module state lookup."""

from __future__ import annotations

from dataclasses import dataclass, field

import structlog
from fastapi import HTTPException, Request

from authz import AuthzReasonCode
from config import RuntimeSettings
from http_api.module_extensions import ApiModuleExtensions
from http_api.ports import (
    AuthzRuntimePort,
    PlatformOpsStorePort,
    ReadinessProbePort,
    TenantContextBinderFn,
)
from runtime.catalog import ApiModuleCatalog, empty_api_module_catalog

logger = structlog.get_logger(__name__)

_EMPTY_API_MODULE_CATALOG: ApiModuleCatalog = empty_api_module_catalog()


@dataclass(frozen=True)
class ApiHostServices:
    """Base immutable DI container attached solely at ``app.state.api_host``."""

    authz_runtime: AuthzRuntimePort | None
    platform_ops_store: PlatformOpsStorePort | None = None
    trusted_proxy_cidrs: tuple[str, ...] = ()
    module_catalog: ApiModuleCatalog | None = None
    module_extensions: ApiModuleExtensions = field(default_factory=ApiModuleExtensions)
    readiness_probe: ReadinessProbePort | None = None
    tenant_context_binder: TenantContextBinderFn | None = None

    def resolved_module_catalog(self) -> ApiModuleCatalog:
        """Return active ApiModuleCatalog or a fail-closed platform-only catalog."""
        return self.module_catalog if self.module_catalog is not None else _EMPTY_API_MODULE_CATALOG


def get_api_host(request: Request) -> ApiHostServices:
    """Resolve ApiHostServices from ``app.state.api_host`` or fail closed with HTTP 503."""
    try:
        host = request.app.state.api_host
    except AttributeError:
        host = None
    if not isinstance(host, ApiHostServices):
        logger.error("api_host_missing_on_app_state")
        raise HTTPException(
            status_code=503,
            detail={
                "code": AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                "message": "Operations API host is not initialized.",
                "remediation_hint": "Attach ApiHostServices to app.state.api_host at startup.",
            },
        )
    return host


def require_module_state[T](
    request: Request,
    module_name: str,
    expected_type: type[T],
) -> T:
    """Resolve strongly-typed module runtime state from ``app.state.api_host`` or fail closed 503."""
    host = get_api_host(request)
    key = module_name.strip().lower()
    raw_state = host.module_extensions.module_state.get(key)
    if not isinstance(raw_state, expected_type):
        logger.error(
            "api_module_state_unconfigured",
            module_name=key,
            expected_type=expected_type.__name__,
        )
        raise HTTPException(
            status_code=503,
            detail={
                "code": "MODULE_RUNTIME_UNAVAILABLE",
                "message": f"Module '{key}' runtime state is not initialized.",
                "remediation_hint": (
                    f"Ensure module '{key}' is enabled and initialized in API lifespan."
                ),
            },
        )
    return raw_state


def get_runtime_settings(request: Request) -> RuntimeSettings:
    """Resolve typed RuntimeSettings from ``app.state.settings`` or fail closed with HTTP 503."""
    try:
        settings = request.app.state.settings
    except AttributeError:
        settings = None
    if not isinstance(settings, RuntimeSettings):
        logger.error("api_runtime_settings_missing_on_app_state")
        raise HTTPException(
            status_code=503,
            detail={
                "code": "RUNTIME_SETTINGS_UNAVAILABLE",
                "message": "Runtime settings are not initialized on this API instance.",
                "remediation_hint": "Attach RuntimeSettings to app.state.settings at startup.",
            },
        )
    return settings
