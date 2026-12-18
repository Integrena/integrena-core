"""End-to-end PG16 verification: Dedicated zero-tenant mode, MT overlay RLS, Enterprise shard, promotion fence."""

from __future__ import annotations

import os
from datetime import UTC, datetime

import asyncpg
import pytest

from control_plane.adapters import (
    SqlAlchemyAppCatalogRepository,
    SqlAlchemyAppSubscriptionRepository,
    SqlAlchemyCellPromotionRepository,
    SqlAlchemyIdempotencyRepository,
    SqlAlchemySaaSTenantRepository,
    SqlAlchemyShardPlacementAdapter,
)
from control_plane.application import (
    PlanDedicatedCellPromotionCommand,
    PlanDedicatedCellPromotionUseCase,
    ProvisionTenantCommand,
    ProvisionTenantUseCase,
    RegisterDatabaseShardCommand,
    RegisterDatabaseShardUseCase,
    SubscribeAppCommand,
    SubscribeAppUseCase,
)
from control_plane.domain import PlanTier, SaasAppSpec, ShardPlacementStrategy
from database import DatabaseProvider
from identity.testing import FakeIdentityProviderAdmin
from sample_saas.domain import WorkspaceItem
from sample_saas.repository import SqlAlchemySampleWorkspaceRepository
from sharding.adapters.database_router import DatabaseRouter
from sharding.adapters.session_provider import TenantScopedSessionProvider
from sharding.adapters.sqlalchemy_topology import SqlAlchemyShardTopologyRepository
from sharding.application.tenant_shard_resolver import TenantShardResolver
from sharding.domain.context import TenantContext, bound_tenant_context

from ._pg_cluster_helpers import pg_cluster_dbs as _pg_cluster_fixture
from ._pg_cluster_helpers import run_migrate

pg_cluster_dbs = _pg_cluster_fixture


@pytest.mark.narrow_integration
async def test_sample_saas_dedicated_mode_omits_tenant_id(
    pg_cluster_dbs: dict[str, str],
) -> None:
    now = datetime(2026, 12, 18, 19, 0, tzinfo=UTC)
    raw_ded = await asyncpg.connect(
        pg_cluster_dbs["ded"].replace("postgresql+asyncpg://", "postgresql://", 1)
    )
    try:
        cols = {
            r["column_name"]
            for r in await raw_ded.fetch(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'sample_workspace_items'"
            )
        }
        assert "tenant_id" not in cols
    finally:
        await raw_ded.close()

    ded_provider = DatabaseProvider.from_url(pg_cluster_dbs["ded"])
    try:
        ded_repo = SqlAlchemySampleWorkspaceRepository(db_provider=ded_provider)
        assert (
            await ded_repo.create_item(
                WorkspaceItem.create(slug="grid-a", title="Dedicated Item", now_utc=now).unwrap()
            )
        ).is_ok
        assert (
            await ded_repo.create_item(
                WorkspaceItem.create(slug="grid-a", title="Dup", now_utc=now).unwrap()
            )
        ).is_err
        assert await ded_repo.get_by_slug("") is None
        found = await ded_repo.get_by_slug("grid-a")
        assert found is not None and found.title == "Dedicated Item"
        assert len(await ded_repo.list_items()) == 1
    finally:
        await ded_provider.close()


@pytest.mark.narrow_integration
async def test_sample_saas_multi_tenant_rls_e2e_lifecycle(
    pg_cluster_dbs: dict[str, str],
) -> None:
    now = datetime(2026, 12, 18, 19, 0, tzinfo=UTC)
    cp_provider = DatabaseProvider.from_url(pg_cluster_dbs["cp"])
    router = DatabaseRouter(control_plane_db_url=pg_cluster_dbs["cp"])
    try:
        apps = SqlAlchemyAppCatalogRepository(control_plane_db=cp_provider)
        tenants = SqlAlchemySaaSTenantRepository(control_plane_db=cp_provider)
        subs = SqlAlchemyAppSubscriptionRepository(control_plane_db=cp_provider)
        promotions = SqlAlchemyCellPromotionRepository(control_plane_db=cp_provider)
        idem = SqlAlchemyIdempotencyRepository(control_plane_db=cp_provider)
        placement = SqlAlchemyShardPlacementAdapter(control_plane_db=cp_provider)
        idp = FakeIdentityProviderAdmin()

        assert (
            await apps.save(SaasAppSpec(app_slug="sample_saas", display_name="Sample SaaS"))
        ).is_ok
        reg = RegisterDatabaseShardUseCase(shard_placement=placement)
        assert (
            await reg.execute(
                RegisterDatabaseShardCommand(
                    shard_id="shard-pool-1",
                    shard_name="Pooled 1",
                    writer_dsn=pg_cluster_dbs["pool_rls"],
                    reader_dsn=pg_cluster_dbs["pool_rls"],
                    routing_strategy=ShardPlacementStrategy.TENANT_REGISTRY,
                )
            )
        ).is_ok
        assert (
            await reg.execute(
                RegisterDatabaseShardCommand(
                    shard_id="shard-ent-1",
                    shard_name="Enterprise 1",
                    writer_dsn=pg_cluster_dbs["ent_rls"],
                    reader_dsn=pg_cluster_dbs["ent_rls"],
                    routing_strategy=ShardPlacementStrategy.TENANT_REGISTRY,
                )
            )
        ).is_ok

        prov = ProvisionTenantUseCase(
            tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: now
        )
        t_free_a = (
            await prov.execute(ProvisionTenantCommand(name="Free A", idempotency_key="sa-1"))
        ).unwrap()
        t_free_b = (
            await prov.execute(ProvisionTenantCommand(name="Free B", idempotency_key="sa-2"))
        ).unwrap()
        t_ent = (
            await prov.execute(
                ProvisionTenantCommand(
                    name="Ent Z",
                    plan_tier=PlanTier.ENTERPRISE,
                    idempotency_key="sa-3",
                    provision_dedicated_realm=True,
                )
            )
        ).unwrap()

        sub_uc = SubscribeAppUseCase(
            apps=apps,
            tenants=tenants,
            subscriptions=subs,
            shard_placement=placement,
            clock=lambda: now,
        )
        assert (
            await placement.bind_tenant_to_shard(
                tenant_id=t_free_a.tenant_id,
                app_slug="sample_saas",
                root_org_unit_id=t_free_a.root_org_unit_id,
                shard_id="shard-pool-1",
            )
        ).is_ok
        assert (
            await placement.bind_tenant_to_shard(
                tenant_id=t_free_b.tenant_id,
                app_slug="sample_saas",
                root_org_unit_id=t_free_b.root_org_unit_id,
                shard_id="shard-pool-1",
            )
        ).is_ok
        ent_sub = (
            await sub_uc.execute(
                SubscribeAppCommand(
                    tenant_id=t_ent.tenant_id,
                    app_slug="sample_saas",
                    plan_tier=PlanTier.ENTERPRISE,
                    dedicated_shard_id="shard-ent-1",
                )
            )
        ).unwrap()
        assert ent_sub.shard_id == "shard-ent-1"

        topology = SqlAlchemyShardTopologyRepository(control_plane_db=router.control_plane_provider)
        resolver = TenantShardResolver(topology_repo=topology, app_slug="sample_saas")
        tenant_db = TenantScopedSessionProvider(resolver=resolver, router=router)
        saas_repo = SqlAlchemySampleWorkspaceRepository(db_provider=tenant_db)

        with bound_tenant_context(
            TenantContext(tenant_id=t_free_a.tenant_id, app_slug="sample_saas")
        ):
            assert (
                await saas_repo.create_item(
                    WorkspaceItem.create(slug="shared-ws", title="Free A WS", now_utc=now).unwrap()
                )
            ).is_ok
            assert [i.title for i in await saas_repo.list_items()] == ["Free A WS"]

        with bound_tenant_context(
            TenantContext(tenant_id=t_free_b.tenant_id, app_slug="sample_saas")
        ):
            assert (
                await saas_repo.create_item(
                    WorkspaceItem.create(slug="shared-ws", title="Free B WS", now_utc=now).unwrap()
                )
            ).is_ok
            assert [i.title for i in await saas_repo.list_items()] == ["Free B WS"]

        with bound_tenant_context(TenantContext(tenant_id=t_ent.tenant_id, app_slug="sample_saas")):
            assert (
                await saas_repo.create_item(
                    WorkspaceItem.create(slug="shared-ws", title="Ent Z WS", now_utc=now).unwrap()
                )
            ).is_ok
            assert [i.title for i in await saas_repo.list_items()] == ["Ent Z WS"]

        promo_res = await PlanDedicatedCellPromotionUseCase(
            tenants=tenants,
            promotions=promotions,
            shard_placement=placement,
            cache_invalidator=resolver.invalidate_tenant,
            clock=lambda: now,
        ).execute(
            PlanDedicatedCellPromotionCommand(
                tenant_id=t_free_a.tenant_id, target_cell_name="cell-free-a"
            )
        )
        assert promo_res.is_ok
        with (
            bound_tenant_context(
                TenantContext(tenant_id=t_free_a.tenant_id, app_slug="sample_saas")
            ),
            pytest.raises(Exception, match="write-fenced"),
        ):
            await saas_repo.create_item(
                WorkspaceItem.create(slug="blocked", title="Should Fail", now_utc=now).unwrap()
            )
        with bound_tenant_context(
            TenantContext(tenant_id=t_free_b.tenant_id, app_slug="sample_saas")
        ):
            assert (
                await saas_repo.create_item(
                    WorkspaceItem.create(
                        slug="free-b-2", title="Free B Still Active", now_utc=now
                    ).unwrap()
                )
            ).is_ok

        # Verify Alembic downgrade base succeeds cleanly on both dedicated & multi-tenant clusters.
        await run_migrate(
            {
                **os.environ,
                "INTEGRENA_ENV": "local",
                "INTEGRENA_TENANCY_MODE": "dedicated",
                "INTEGRENA_DATABASE_URL": pg_cluster_dbs["ded"],
                "INTEGRENA_ENABLED_MODULES": "sample_saas",
            },
            "downgrade",
            "base",
        )
        await run_migrate(
            {
                **os.environ,
                "INTEGRENA_ENV": "local",
                "INTEGRENA_TENANCY_MODE": "multi_tenant",
                "INTEGRENA_DATABASE_URL": pg_cluster_dbs["pool_admin"],
                "INTEGRENA_CONTROL_PLANE_DATABASE_URL": pg_cluster_dbs["cp"],
                "INTEGRENA_ENABLED_MODULES": "sample_saas",
            },
            "--mt-scope",
            "data-plane",
            "downgrade",
            "base",
        )
    finally:
        await router.close_all()
        await cp_provider.close()
