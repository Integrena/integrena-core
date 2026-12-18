"""IoC contracts between the API composition root and multi-tenant tenancy bundles."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass

from temporalio.client import Interceptor as ClientInterceptor

from authz import AuthzDirectoryPort, TenantRequestScopeResolverPort
from config import RuntimeSettings
from database import SessionProviderPort
from http_api.ports import (
    AuthenticatedOperator,
    ReadinessProbePort,
    TenantContextBinderFn,
)
from secret_store import SecretProviderPort
from security import TokenCipherPort
from storage import ObjectStoragePort
from temporal import WorkflowTenantScopePort
from webhooks import WebhookIngressDirectoryPort


@dataclass(frozen=True)
class ApiTenancyContext:
    """Host inputs passed into `integrena.tenancy` API bundle factory at startup."""

    settings: RuntimeSettings
    base_object_storage: ObjectStoragePort
    base_secret_provider: SecretProviderPort | None = None
    token_cipher: TokenCipherPort | None = None
    base_authz_directory: AuthzDirectoryPort | None = None


@dataclass(frozen=True)
class ApiTenancyBundle:
    """Protocol-typed multi-tenant adapters returned by an `integrena.tenancy` API factory."""

    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    readiness_probe: ReadinessProbePort
    tenant_scope_resolver: TenantRequestScopeResolverPort
    tenant_context_binder: TenantContextBinderFn
    workflow_scope: WorkflowTenantScopePort
    authz_directory: AuthzDirectoryPort
    webhook_directory: WebhookIngressDirectoryPort
    secret_provider: SecretProviderPort | None = None
    ingress_tenant_binder: Callable[[str, str], AbstractContextManager[None]] | None = None
    temporal_client_interceptors: tuple[ClientInterceptor, ...] = ()
    oauth2_db_provider: SessionProviderPort | None = None
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()


__all__ = [
    "ApiTenancyBundle",
    "ApiTenancyContext",
    "AuthenticatedOperator",
]
