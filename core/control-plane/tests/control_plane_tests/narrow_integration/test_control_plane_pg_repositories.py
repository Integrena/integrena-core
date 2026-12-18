"""Narrow integration tests verifying Control Plane repos, shards, and write-fence on PG16."""

from __future__ import annotations

import asyncio
import os
import secrets
import subprocess
import sys
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
import pytest_asyncio

from control_plane.adapters import (
    SqlAlchemyAppCatalogRepository,
    SqlAlchemyAppSubscriptionRepository,
    SqlAlchemyCellPromotionRepository,
    SqlAlchemyControlPlaneUnitOfWork,
    SqlAlchemyIdempotencyRepository,
    SqlAlchemySaaSTenantRepository,
    SqlAlchemyShardPlacementAdapter,
)
from control_plane.application import (
    InviteTenantUserCommand,
    InviteTenantUserUseCase,
    PlanDedicatedCellPromotionCommand,
    PlanDedicatedCellPromotionUseCase,
    ProvisionTenantCommand,
    ProvisionTenantUseCase,
    RegisterDatabaseShardCommand,
    RegisterDatabaseShardUseCase,
    SubscribeAppCommand,
    SubscribeAppUseCase,
)
from control_plane.domain import (
    PlanTier,
    SaasAppSpec,
    SaaSTenant,
    ShardPlacementStrategy,
    TenantLifecycleStatus,
)
from database import DatabaseProvider
from database.utils import normalize_to_asyncpg
from identity.adapters import SqlAlchemyUserDirectoryRepository
from identity.testing import FakeIdentityProviderAdmin
from sharding.adapters.sqlalchemy_topology import SqlAlchemyShardTopologyRepository
from sharding.domain.constants import DatabaseShardStatus

_REPO_ROOT = Path(__file__).resolve().parents[5]


def _replace_db_name(dsn: str, db_name: str) -> str:
    parsed = urlsplit(normalize_to_asyncpg(dsn))
    return urlunsplit((parsed.scheme, parsed.netloc, f"/{db_name}", parsed.query, parsed.fragment))


@pytest_asyncio.fixture
async def cp_pg_db() -> AsyncIterator[str]:
    """Create ephemeral PG16 DB and upgrade all ``--mt-scope control-plane`` heads."""
    base_url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    db_name = f"test_cp_saas_{secrets.token_hex(4)}"
    raw_admin = normalize_to_asyncpg(base_url).replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(raw_admin)
    try:
        await conn.execute(f'CREATE DATABASE "{db_name}"')
    finally:
        await conn.close()

    ephemeral_dsn = _replace_db_name(base_url, db_name)
    try:
        mig_env = {
            **os.environ,
            "INTEGRENA_ENV": "local",
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
            "INTEGRENA_DATABASE_URL": ephemeral_dsn,
            "INTEGRENA_CONTROL_PLANE_DATABASE_URL": ephemeral_dsn,
            "INTEGRENA_ENABLED_MODULES": "",
        }
        proc = await asyncio.to_thread(
            lambda: subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "runtime.migrate",
                    "--mt-scope",
                    "control-plane",
                    "upgrade",
                    "heads",
                ],
                cwd=str(_REPO_ROOT),
                env=mig_env,
                capture_output=True,
                text=True,
                check=False,
                timeout=60,
            )
        )
        assert proc.returncode == 0, (
            f"Control-plane migration failed:\n{proc.stdout}\n{proc.stderr}"
        )
        yield ephemeral_dsn
    finally:
        cleanup = await asyncpg.connect(raw_admin)
        try:
            await cleanup.execute(
                f"""
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = '{db_name}' AND pid <> pg_backend_pid()
                """
            )
            await cleanup.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        finally:
            await cleanup.close()


@pytest.mark.narrow_integration
async def test_pg16_control_plane_hybrid_placement(cp_pg_db: str) -> None:
    provider = DatabaseProvider.from_url(cp_pg_db)
    now = datetime(2026, 12, 18, 17, 0, tzinfo=UTC)
    try:
        apps = SqlAlchemyAppCatalogRepository(control_plane_db=provider)
        tenants = SqlAlchemySaaSTenantRepository(control_plane_db=provider)
        subs = SqlAlchemyAppSubscriptionRepository(control_plane_db=provider)
        idem = SqlAlchemyIdempotencyRepository(control_plane_db=provider)
        promotions = SqlAlchemyCellPromotionRepository(control_plane_db=provider)
        uow = SqlAlchemyControlPlaneUnitOfWork(control_plane_db=provider)
        placement = SqlAlchemyShardPlacementAdapter(control_plane_db=provider, clock=lambda: now)
        users = SqlAlchemyUserDirectoryRepository(control_plane_db=provider)
        topology = SqlAlchemyShardTopologyRepository(control_plane_db=provider)
        idp = FakeIdentityProviderAdmin()

        assert (
            await apps.save(SaasAppSpec(app_slug="sample_saas", display_name="Sample SaaS"))
        ).is_ok

        reg = RegisterDatabaseShardUseCase(shard_placement=placement)
        assert (
            await reg.execute(
                RegisterDatabaseShardCommand(
                    shard_id="shard-pool",
                    shard_name="Pooled",
                    writer_dsn=cp_pg_db,
                    reader_dsn=cp_pg_db,
                    routing_strategy=ShardPlacementStrategy.TENANT_REGISTRY,
                )
            )
        ).is_ok
        assert (
            await reg.execute(
                RegisterDatabaseShardCommand(
                    shard_id="shard-dedicated-ent",
                    shard_name="Enterprise Dedicated",
                    writer_dsn=cp_pg_db,
                    reader_dsn=cp_pg_db,
                    routing_strategy=ShardPlacementStrategy.TENANT_REGISTRY,
                )
            )
        ).is_ok

        prov = ProvisionTenantUseCase(
            tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: now
        )
        t_free = (
            await prov.execute(ProvisionTenantCommand(name="Free Peer", idempotency_key="pg-f"))
        ).unwrap()
        t_ent = (
            await prov.execute(
                ProvisionTenantCommand(
                    name="Ent Cust",
                    plan_tier=PlanTier.ENTERPRISE,
                    idempotency_key="pg-e",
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
            await sub_uc.execute(
                SubscribeAppCommand(
                    tenant_id=t_free.tenant_id, app_slug="sample_saas", plan_tier=PlanTier.FREE
                )
            )
        ).is_ok
        ent_sub = (
            await sub_uc.execute(
                SubscribeAppCommand(
                    tenant_id=t_ent.tenant_id,
                    app_slug="sample_saas",
                    plan_tier=PlanTier.ENTERPRISE,
                    dedicated_shard_id="shard-dedicated-ent",
                )
            )
        ).unwrap()
        assert ent_sub.shard_id == "shard-dedicated-ent"

        inv = await InviteTenantUserUseCase(
            tenants=tenants,
            idempotency=idem,
            uow=uow,
            idp_admin=idp,
            clock=lambda: now,
        ).execute(
            InviteTenantUserCommand(
                tenant_id=t_free.tenant_id,
                email="free@peer.test",
                display_name="Free User",
                role_code="ops_operator",
                idempotency_key="pg-inv-1",
            )
        )
        assert inv.is_ok
        assert await users.find_by_email("free@peer.test") is not None

        # Verify atomic UoW rollback when exiting without commit().
        rollback_tenant = SaaSTenant(
            tenant_id="tnt_rollback",
            name="Rollback Tenant",
            slug="rollback-tenant",
            plan_tier=PlanTier.FREE,
            root_org_unit_id="org_rb",
            lifecycle_status=TenantLifecycleStatus.ACTIVE,
            idp_issuer=None,
            idp_realm_name=None,
            created_at_utc=now,
            updated_at_utc=now,
        )
        async with uow.begin() as tx:
            assert (await tx.tenants.save(rollback_tenant)).is_ok
        assert await tenants.get_by_id("tnt_rollback") is None

        # Freeze ONLY t_free for Dedicated Cell export; t_ent stays ACTIVE on sharding topology!
        promo = await PlanDedicatedCellPromotionUseCase(
            tenants=tenants,
            promotions=promotions,
            shard_placement=placement,
            clock=lambda: now,
        ).execute(
            PlanDedicatedCellPromotionCommand(
                tenant_id=t_free.tenant_id, target_cell_name="cell-free-promoted"
            )
        )
        assert promo.is_ok

        ep_free = await topology.get_tenant_shard_endpoint(
            tenant_id=t_free.tenant_id, app_slug="sample_saas"
        )
        ep_ent = await topology.get_tenant_shard_endpoint(
            tenant_id=t_ent.tenant_id, app_slug="sample_saas"
        )
        assert ep_free is not None and ep_free.status is DatabaseShardStatus.WRITE_FENCED
        assert ep_ent is not None and ep_ent.status is DatabaseShardStatus.ACTIVE
    finally:
        await provider.close()
