"""Worker-container-only multi-tenant runtime bundle factory (`sharding[worker]`)."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator

from runtime.worker import WorkerTenancyBundle, WorkerTenancyContext
from sharding.adapters.database_router import DatabaseRouter
from sharding.adapters.object_storage import TenantScopedObjectStorage
from sharding.adapters.secret_provider import TenantScopedSecretProvider
from sharding.adapters.session_provider import TenantScopedSessionProvider
from sharding.adapters.sqlalchemy_topology import SqlAlchemyShardTopologyRepository
from sharding.adapters.temporal_activity_interceptor import TenantContextActivityInterceptor
from sharding.adapters.temporal_client_interceptor import TenantContextClientInterceptor
from sharding.application.tenant_shard_resolver import TenantShardResolver
from sharding.application.workflow_scope import PrefixTenantWorkflowScope
from sharding.domain.context import TenantContext, bound_tenant_context
from sharding.temporal_sandbox import TenantContextWorkflowInterceptor


def build_worker_tenancy_bundle(context: WorkerTenancyContext) -> WorkerTenancyBundle:
    """Assemble Worker-only multi-tenant SessionProvider, ObjectStorage & Temporal interceptors."""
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

    @contextlib.contextmanager
    def _bind_tenant(tenant_id: str) -> Iterator[None]:
        ctx = TenantContext(tenant_id=tenant_id, app_slug=settings.mt_app_slug)
        with bound_tenant_context(ctx):
            yield

    async def _list_active_tenant_ids() -> tuple[str, ...]:
        entries = await topology_repo.list_active_tenants(settings.mt_app_slug)
        return tuple(entry.tenant_id for entry in entries)

    return WorkerTenancyBundle(
        db_provider=tenant_db,
        object_storage=tenant_storage,
        workflow_scope=PrefixTenantWorkflowScope(),
        bound_tenant_scope=_bind_tenant,
        list_active_tenant_ids=_list_active_tenant_ids,
        ping=router.ping_control_plane,
        secret_provider=tenant_secrets,
        temporal_client_interceptors=(TenantContextClientInterceptor(),),
        temporal_worker_interceptors=(
            TenantContextWorkflowInterceptor(),
            TenantContextActivityInterceptor(app_slug=settings.mt_app_slug),
        ),
        passthrough_modules=("sharding.temporal_sandbox",),
        closers=(("sharding_database_router", router.close_all),),
    )
