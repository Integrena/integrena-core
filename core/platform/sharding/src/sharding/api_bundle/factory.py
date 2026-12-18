"""API-container-only multi-tenant runtime bundle factory (`sharding[api]`)."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator

from authz import InMemoryAuthzDirectory
from runtime.api import (
    ApiTenancyBundle,
    ApiTenancyContext,
    AuthenticatedOperator,
    ReadinessProbePort,
)
from sharding.adapters.database_router import DatabaseRouter
from sharding.adapters.object_storage import TenantScopedObjectStorage
from sharding.adapters.secret_provider import TenantScopedSecretProvider
from sharding.adapters.session_provider import TenantScopedSessionProvider
from sharding.adapters.sqlalchemy_topology import SqlAlchemyShardTopologyRepository
from sharding.adapters.sqlalchemy_webhook_directory import SqlAlchemyWebhookIngressDirectory
from sharding.adapters.temporal_client_interceptor import TenantContextClientInterceptor
from sharding.application.request_scope import (
    AuthzTenantScopeResolver,
    TenantRootAuthzDirectoryAdapter,
)
from sharding.application.tenant_shard_resolver import TenantShardResolver
from sharding.application.workflow_scope import PrefixTenantWorkflowScope
from sharding.domain.context import TenantContext, bound_tenant_context


class _ControlPlaneReadinessProbe(ReadinessProbePort):
    def __init__(self, *, router: DatabaseRouter) -> None:
        self._router = router

    async def ping(self) -> bool:
        return await self._router.ping_control_plane()


def build_api_tenancy_bundle(context: ApiTenancyContext) -> ApiTenancyBundle:
    """Assemble API-only multi-tenant SessionProvider, ObjectStorage, Authz, Webhook & Temporal adapters."""
    settings = context.settings
    cp_url = settings.control_plane_database_url or settings.database_url
    router = DatabaseRouter(
        control_plane_db_url=cp_url,
        statement_cache_size=settings.db_statement_cache_size,
    )
    topology_repo = SqlAlchemyShardTopologyRepository(
        control_plane_db=router.control_plane_provider,
    )
    shard_resolver = TenantShardResolver(
        topology_repo=topology_repo,
        app_slug=settings.mt_app_slug,
    )
    tenant_db = TenantScopedSessionProvider(
        resolver=shard_resolver,
        router=router,
    )
    tenant_storage = TenantScopedObjectStorage(
        inner=context.base_object_storage,
        base_uri=f"{settings.object_store_scheme.value}://{settings.object_store_bucket}",
    )
    tenant_secrets = (
        TenantScopedSecretProvider(inner=context.base_secret_provider)
        if context.base_secret_provider is not None
        else None
    )
    webhook_directory = SqlAlchemyWebhookIngressDirectory(
        control_plane_db=router.control_plane_provider,
    )
    scope_resolver = AuthzTenantScopeResolver(app_slug=settings.mt_app_slug)
    base_dir = context.base_authz_directory or InMemoryAuthzDirectory()
    authz_dir = TenantRootAuthzDirectoryAdapter(base_directory=base_dir)

    @contextlib.contextmanager
    def _bind_operator_tenant(operator: AuthenticatedOperator) -> Iterator[None]:
        if not operator.tenant_id:
            raise PermissionError(
                "MISSING_TENANT_CONTEXT: Multi-tenant route invoked without verified operator tenant_id."
            )
        ctx = TenantContext(
            tenant_id=operator.tenant_id,
            app_slug=operator.app_slug or settings.mt_app_slug,
            org_unit_id=operator.org_unit_id,
        )
        with bound_tenant_context(ctx):
            yield

    @contextlib.contextmanager
    def _bind_ingress_tenant(tenant_id: str, app_slug: str) -> Iterator[None]:
        ctx = TenantContext(tenant_id=tenant_id, app_slug=app_slug or settings.mt_app_slug)
        with bound_tenant_context(ctx):
            yield

    return ApiTenancyBundle(
        db_provider=tenant_db,
        object_storage=tenant_storage,
        readiness_probe=_ControlPlaneReadinessProbe(router=router),
        tenant_scope_resolver=scope_resolver,
        tenant_context_binder=_bind_operator_tenant,
        workflow_scope=PrefixTenantWorkflowScope(),
        authz_directory=authz_dir,
        webhook_directory=webhook_directory,
        secret_provider=tenant_secrets,
        ingress_tenant_binder=_bind_ingress_tenant,
        temporal_client_interceptors=(TenantContextClientInterceptor(),),
        oauth2_db_provider=tenant_db,
        closers=(("sharding_database_router", router.close_all),),
    )
