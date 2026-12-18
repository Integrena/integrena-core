"""Single unified FastAPI host container (app.state.api_host) and typed plugin state lookup."""

from __future__ import annotations

from dataclasses import dataclass, field

import structlog
from fastapi import HTTPException, Request

from authz import AuthzReasonCode
from config import RuntimeSettings
from http_api.plugin import ApiPluginRuntimeExtensions
from http_api.ports import AuthzRuntimePort, PlatformOpsStorePort
from plugins.api import ApiPluginBundle, compose_api_plugin_bundle

logger = structlog.get_logger(__name__)

_EMPTY_API_PLUGIN_BUNDLE: ApiPluginBundle = compose_api_plugin_bundle(())


@dataclass(frozen=True)
class ApiHostServices:
    """Base immutable DI container attached solely at ``app.state.api_host``."""

    authz_runtime: AuthzRuntimePort | None
    platform_ops_store: PlatformOpsStorePort | None = None
    trusted_proxy_cidrs: tuple[str, ...] = ()
    plugin_bundle: ApiPluginBundle | None = None
    plugin_extensions: ApiPluginRuntimeExtensions = field(
        default_factory=ApiPluginRuntimeExtensions
    )

    def resolved_plugin_bundle(self) -> ApiPluginBundle:
        """Return active ApiPluginBundle or a fail-closed empty platform bundle."""
        return self.plugin_bundle if self.plugin_bundle is not None else _EMPTY_API_PLUGIN_BUNDLE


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


def require_plugin_state[T](
    request: Request,
    plugin_name: str,
    expected_type: type[T],
) -> T:
    """Resolve strongly-typed plugin runtime state from ``app.state.api_host`` or fail closed 503."""
    host = get_api_host(request)
    key = plugin_name.strip().lower()
    raw_state = host.plugin_extensions.plugin_state.get(key)
    if not isinstance(raw_state, expected_type):
        logger.error(
            "api_plugin_state_unconfigured",
            plugin_name=key,
            expected_type=expected_type.__name__,
        )
        raise HTTPException(
            status_code=503,
            detail={
                "code": "PLUGIN_RUNTIME_UNAVAILABLE",
                "message": f"Solution plugin '{key}' runtime state is not initialized.",
                "remediation_hint": (
                    f"Ensure plugin '{key}' is enabled and initialized in API lifespan."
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
