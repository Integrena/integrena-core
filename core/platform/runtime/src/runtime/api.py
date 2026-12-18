"""API-container-only module resolution, router mounting, and runtime extension contracts."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from fastapi import APIRouter, FastAPI
from starlette.routing import BaseRoute, Mount, Route, WebSocketRoute

from connections import ConnectorCatalogItemDto
from connectors import build_builtin_manifest_registry
from http_api.module_extensions import (
    ApiHostContext,
    ApiModuleExtensions,
    compose_api_module_extensions,
)
from http_api.ports import AuthenticatedOperator, ReadinessProbePort
from http_api.tenancy_ports import ApiTenancyBundle, ApiTenancyContext
from runtime.catalog import (
    DEFAULT_API_TITLE,
    ApiModuleCatalog,
    empty_api_module_catalog,
)
from runtime.catalog import (
    compose_api_module_catalog as _compose_base_catalog,
)
from runtime.loader import resolve_callable_ref
from runtime.manifest import ModuleManifest, TenancyManifest

_PATH_PARAM_RE = re.compile(r"\{[^}:]+(?::([^}]+))?\}")


@dataclass(frozen=True)
class ApiModuleSpec:
    """Lazy API-only registration returned by ``ModuleManifest.api_module_factory``."""

    name: str
    routers: tuple[APIRouter, ...] = ()
    build_extensions: Callable[[ApiHostContext], ApiModuleExtensions] | None = None

    def __post_init__(self) -> None:
        clean = self.name.strip().lower()
        if not clean:
            raise ValueError("ApiModuleSpec.name must be non-empty.")
        object.__setattr__(self, "name", clean)


def resolve_api_modules(manifests: Sequence[ModuleManifest]) -> tuple[ApiModuleSpec, ...]:
    """Lazily resolve ``api_module_factory`` for each enabled ``ModuleManifest``."""
    resolved: list[ApiModuleSpec] = []
    for manifest in manifests:
        if manifest.api_module_factory is None:
            continue
        factory_res = resolve_callable_ref(manifest.api_module_factory)
        if factory_res.is_err:
            err = factory_res.unwrap_err()
            raise RuntimeError(
                f"Failed to load API module factory for '{manifest.name}': {err.message}"
            )
        factory = factory_res.unwrap()
        if not callable(factory):
            raise TypeError(
                f"API module factory for '{manifest.name}' is not callable "
                f"(got {type(factory).__name__})."
            )
        spec = factory()
        if not isinstance(spec, ApiModuleSpec):
            raise TypeError(
                f"API module factory for '{manifest.name}' returned {type(spec).__name__}, "
                "expected ApiModuleSpec."
            )
        if spec.name != manifest.name:
            raise ValueError(
                f"API module factory for '{manifest.name}' returned mismatched name '{spec.name}'."
            )
        resolved.append(spec)
    return tuple(resolved)


def _normalize_route_path(path: str) -> str:
    stripped = path.rstrip("/") or "/"
    return _PATH_PARAM_RE.sub(
        lambda match: f"{{:{match.group(1)}}}" if match.group(1) else "{}",
        stripped,
    )


class _IncludeContextProtocol(Protocol):
    @property
    def prefix(self) -> str: ...


class _OriginalRouterProtocol(Protocol):
    @property
    def routes(self) -> Sequence[BaseRoute]: ...


@runtime_checkable
class _NestedRouterProtocol(Protocol):
    @property
    def include_context(self) -> _IncludeContextProtocol: ...

    @property
    def original_router(self) -> _OriginalRouterProtocol: ...


def _iter_route_signatures(
    routes: Sequence[BaseRoute],
    *,
    prefix: str = "",
) -> list[tuple[str, str]]:
    sigs: list[tuple[str, str]] = []
    for route in routes:
        if isinstance(route, _NestedRouterProtocol):
            nested_prefix = f"{prefix}{route.include_context.prefix}"
            sigs.extend(_iter_route_signatures(route.original_router.routes, prefix=nested_prefix))
        elif isinstance(route, Route):
            norm_path = _normalize_route_path(f"{prefix}{route.path}")
            for method in sorted(route.methods or ()):
                sigs.append((method.upper(), norm_path))
        elif isinstance(route, WebSocketRoute):
            sigs.append(("WEBSOCKET", _normalize_route_path(f"{prefix}{route.path}")))
        elif isinstance(route, Mount):
            sigs.append(("MOUNT", _normalize_route_path(f"{prefix}{route.path}")))
    return sigs


def mount_module_routers(app: FastAPI, modules: Sequence[ApiModuleSpec]) -> None:
    """Mount routers contributed by ``ApiModuleSpec`` instances with fail-closed conflict checks."""
    existing: set[tuple[str, str]] = set(_iter_route_signatures(app.routes))
    for module_spec in modules:
        for router in module_spec.routers:
            incoming_list = _iter_route_signatures(router.routes)
            seen_in_router: set[tuple[str, str]] = set()
            duplicates: set[tuple[str, str]] = set()
            for sig in incoming_list:
                if sig in existing or sig in seen_in_router:
                    duplicates.add(sig)
                seen_in_router.add(sig)
            if duplicates:
                raise ValueError(
                    f"Module '{module_spec.name}' attempted to mount conflicting HTTP routes: "
                    f"{sorted(duplicates)}."
                )
            app.include_router(router)
            existing.update(seen_in_router)


def compose_api_module_catalog(
    manifests: Sequence[ModuleManifest] = (),
    *,
    connector_items: Sequence[ConnectorCatalogItemDto] | None = None,
) -> ApiModuleCatalog:
    """Compose ``ApiModuleCatalog`` hydrated with the common 16-connector catalog for API hosts."""
    resolved_connectors = (
        tuple(connector_items)
        if connector_items is not None
        else build_builtin_manifest_registry().catalog_items()
    )
    return _compose_base_catalog(manifests, connector_items=resolved_connectors)


def resolve_api_tenancy_bundle(
    manifest: TenancyManifest,
    context: ApiTenancyContext,
) -> ApiTenancyBundle:
    """Resolve and invoke ``TenancyManifest.api_tenancy_factory`` (fail-closed)."""
    if manifest.api_tenancy_factory is None:
        raise ValueError(
            f"TenancyManifest '{manifest.name}' does not define an api_tenancy_factory."
        )
    factory_res = resolve_callable_ref(manifest.api_tenancy_factory)
    if factory_res.is_err:
        err = factory_res.unwrap_err()
        raise RuntimeError(
            f"Failed to load API tenancy factory for '{manifest.name}': {err.message}"
        )
    factory = factory_res.unwrap()
    if not callable(factory):
        raise TypeError(
            f"API tenancy factory for '{manifest.name}' is not callable "
            f"(got {type(factory).__name__})."
        )
    bundle = factory(context)
    if not isinstance(bundle, ApiTenancyBundle):
        raise TypeError(
            f"API tenancy factory for '{manifest.name}' returned {type(bundle).__name__}, "
            "expected ApiTenancyBundle."
        )
    return bundle


__all__ = [
    "DEFAULT_API_TITLE",
    "ApiHostContext",
    "ApiModuleCatalog",
    "ApiModuleExtensions",
    "ApiModuleSpec",
    "ApiTenancyBundle",
    "ApiTenancyContext",
    "AuthenticatedOperator",
    "ReadinessProbePort",
    "compose_api_module_catalog",
    "compose_api_module_extensions",
    "empty_api_module_catalog",
    "mount_module_routers",
    "resolve_api_modules",
    "resolve_api_tenancy_bundle",
]
