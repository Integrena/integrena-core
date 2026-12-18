"""Narrow integration tests verifying live PostgreSQL 16 MT RLS, composite FKs, and constraints."""

from __future__ import annotations

import asyncio
import os
import secrets
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from database.utils import normalize_to_asyncpg
from sharding.adapters.database_router import DatabaseRouter
from sharding.adapters.session_provider import TenantScopedSessionProvider
from sharding.adapters.sqlalchemy_topology import SqlAlchemyShardTopologyRepository
from sharding.adapters.sqlalchemy_webhook_directory import SqlAlchemyWebhookIngressDirectory
from sharding.application.tenant_shard_resolver import TenantShardResolver
from sharding.domain.constants import (
    DatabaseShardStatus,
    ShardRoutingStrategy,
    TenantDirectoryStatus,
)
from sharding.domain.context import TenantContext, bound_tenant_context

_REPO_ROOT = Path(__file__).resolve().parents[6]


def _replace_db_name(dsn: str, db_name: str, *, role: tuple[str, str] | None = None) -> str:
    parsed = urlsplit(normalize_to_asyncpg(dsn))
    if role is not None:
        host_part = parsed.hostname or "localhost"
        port_part = f":{parsed.port}" if parsed.port else ""
        netloc = f"{role[0]}:{role[1]}@{host_part}{port_part}"
    else:
        netloc = parsed.netloc
    return urlunsplit((parsed.scheme, netloc, f"/{db_name}", parsed.query, parsed.fragment))


@pytest_asyncio.fixture
async def mt_pg_env() -> AsyncIterator[tuple[str, str, str]]:
    """Create ephemeral PG16 database + non-superuser role, run Alembic heads, yield DSNs."""
    admin_url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    suffix = secrets.token_hex(4)
    db_name = f"test_sharding_rls_{suffix}"
    rls_role = f"sharding_rls_user_{suffix}"
    rls_pass = "rls_test_secret_123"

    raw_admin_pg = normalize_to_asyncpg(admin_url).replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    admin_conn = await asyncpg.connect(raw_admin_pg)
    try:
        await admin_conn.execute(f'CREATE DATABASE "{db_name}"')
        await admin_conn.execute(
            f"CREATE ROLE \"{rls_role}\" LOGIN PASSWORD '{rls_pass}' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE"
        )
    finally:
        await admin_conn.close()

    ephemeral_admin_url = _replace_db_name(admin_url, db_name)
    ephemeral_rls_url = _replace_db_name(admin_url, db_name, role=(rls_role, rls_pass))

    try:
        mig_env = {
            **os.environ,
            "INTEGRENA_ENV": "local",
            "INTEGRENA_DATABASE_URL": ephemeral_admin_url,
            "INTEGRENA_CONTROL_PLANE_DATABASE_URL": ephemeral_admin_url,
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
            "INTEGRENA_ENABLED_MODULES": "",
        }

        def _run_upgrade() -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [sys.executable, "-m", "runtime.migrate", "upgrade", "heads"],
                cwd=str(_REPO_ROOT),
                env=mig_env,
                capture_output=True,
                text=True,
                check=False,
                timeout=60,
            )

        proc = await asyncio.to_thread(_run_upgrade)
        assert proc.returncode == 0, f"Alembic upgrade failed:\n{proc.stdout}\n{proc.stderr}"

        db_conn = await asyncpg.connect(
            ephemeral_admin_url.replace("postgresql+asyncpg://", "postgresql://", 1)
        )
        try:
            await db_conn.execute(f'GRANT USAGE ON SCHEMA public TO "{rls_role}"')
            await db_conn.execute(
                f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "{rls_role}"'
            )
            await db_conn.execute(
                f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO "{rls_role}"'
            )
        finally:
            await db_conn.close()

        yield ephemeral_admin_url, ephemeral_rls_url, rls_role
    finally:
        cleanup = await asyncpg.connect(raw_admin_pg)
        try:
            await cleanup.execute(
                f"""
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = '{db_name}' AND pid <> pg_backend_pid()
                """
            )
            await cleanup.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
            await cleanup.execute(f'DROP ROLE IF EXISTS "{rls_role}"')
        finally:
            await cleanup.close()


@pytest.mark.narrow_integration
async def test_pg16_rls_isolation_composite_fk_lifecycle(
    mt_pg_env: tuple[str, str, str],
) -> None:
    admin_url, rls_url, _role = mt_pg_env
    router = DatabaseRouter(control_plane_db_url=admin_url)
    topology_repo = SqlAlchemyShardTopologyRepository(
        control_plane_db=router.control_plane_provider
    )
    webhook_dir = SqlAlchemyWebhookIngressDirectory(control_plane_db=router.control_plane_provider)
    resolver = TenantShardResolver(topology_repo=topology_repo, app_slug="platform")
    tenant_db = TenantScopedSessionProvider(resolver=resolver, router=router)

    try:
        # 1. Seed Control Plane shard + tenants + webhook directory
        async with router.control_plane_provider.transaction() as cp:
            await cp.execute(
                text(
                    """
                    INSERT INTO control_database_shards (id, name, writer_dsn, reader_dsn, routing_strategy, status, created_at_utc, updated_at_utc)
                    VALUES ('shard-primary', 'Primary', :dsn, :dsn, :strat, :status, now(), now())
                    """
                ),
                {
                    "dsn": rls_url,
                    "strat": ShardRoutingStrategy.TENANT_REGISTRY.value,
                    "status": DatabaseShardStatus.ACTIVE.value,
                },
            )
            for tid in ("tenant-a", "tenant-b"):
                await cp.execute(
                    text(
                        """
                        INSERT INTO control_tenants (tenant_id, app_slug, root_org_unit_id, shard_id, status, created_at_utc, updated_at_utc)
                        VALUES (:tid, 'platform', :org, 'shard-primary', :status, now(), now())
                        """
                    ),
                    {
                        "tid": tid,
                        "org": f"org_{tid}",
                        "status": TenantDirectoryStatus.ACTIVE.value,
                    },
                )
        assert (
            await webhook_dir.reserve_slug(
                endpoint_slug="shared-slug", tenant_id="tenant-a", app_slug="platform"
            )
        ).is_ok
        assert (
            await webhook_dir.reserve_slug(
                endpoint_slug="shared-slug", tenant_id="tenant-b", app_slug="platform"
            )
        ).is_err

        # 2. Both tenants insert identical natural-key slugs & dedup keys (multi-tenant UQ parity)
        with bound_tenant_context(TenantContext(tenant_id="tenant-a", app_slug="platform")):
            async with tenant_db.transaction() as s_a:
                await s_a.execute(
                    text(
                        """
                        INSERT INTO connections (id, slug, name, category, vendor, protocol, endpoint_url)
                        VALUES ('conn_a1', 'erp-prod', 'ERP A', 'ERP', 'sap', 'REST', 'https://erp-a.test')
                        """
                    )
                )
                await s_a.execute(
                    text(
                        """
                        INSERT INTO webhook_endpoints (id, endpoint_slug, name, verification_strategy, primary_secret_ref, bound_connection_id)
                        VALUES ('wh_a1', 'hook-1', 'Hook A', 'HMAC_SHA256', 'sec_a', 'conn_a1')
                        """
                    )
                )
                await s_a.execute(
                    text(
                        """
                        INSERT INTO raw_event_audit (id, source_system, correlation_id, event_type, external_dedup_key, payload_sha256, bronze_uri, status)
                        VALUES ('raw_a1', 'webhook', 'cor-1', 'meter.read', 'ext-key-1', 'a', 'tenants/tenant-a/b/1', 'RECEIVED')
                        """
                    )
                )

        with bound_tenant_context(TenantContext(tenant_id="tenant-b", app_slug="platform")):
            async with tenant_db.transaction() as s_b:
                await s_b.execute(
                    text(
                        """
                        INSERT INTO connections (id, slug, name, category, vendor, protocol, endpoint_url)
                        VALUES ('conn_b1', 'erp-prod', 'ERP B', 'ERP', 'sap', 'REST', 'https://erp-b.test')
                        """
                    )
                )
                await s_b.execute(
                    text(
                        """
                        INSERT INTO raw_event_audit (id, source_system, correlation_id, event_type, external_dedup_key, payload_sha256, bronze_uri, status)
                        VALUES ('raw_b1', 'webhook', 'cor-1', 'meter.read', 'ext-key-1', 'b', 'tenants/tenant-b/b/1', 'RECEIVED')
                        """
                    )
                )
                slugs_b = (await s_b.execute(text("SELECT id, slug FROM connections"))).all()
                assert slugs_b == [("conn_b1", "erp-prod")]

        # 3. Cross-tenant composite FK blocked & ON DELETE SET NULL (bound_connection_id) preserves tenant_id
        with (
            bound_tenant_context(TenantContext(tenant_id="tenant-b", app_slug="platform")),
            pytest.raises(IntegrityError),
        ):
            async with tenant_db.transaction() as s_b_fk:
                await s_b_fk.execute(
                    text(
                        """
                            INSERT INTO webhook_endpoints (id, endpoint_slug, name, verification_strategy, primary_secret_ref, bound_connection_id)
                            VALUES ('wh_b_cross', 'hook-cross', 'Cross Hook', 'HMAC_SHA256', 'sec_b', 'conn_a1')
                            """
                    )
                )

        with bound_tenant_context(TenantContext(tenant_id="tenant-a", app_slug="platform")):
            async with tenant_db.transaction() as s_del:
                await s_del.execute(text("DELETE FROM connections WHERE id = 'conn_a1'"))
            async with tenant_db.read_only_snapshot_session() as s_snap:
                row = (
                    await s_snap.execute(
                        text(
                            "SELECT id, tenant_id, bound_connection_id FROM webhook_endpoints WHERE id = 'wh_a1'"
                        )
                    )
                ).one()
                assert row == ("wh_a1", "tenant-a", None)

        # 4. Direct query & write with NOBYPASSRLS role without GUC fail closed cleanly
        raw_conn = await asyncpg.connect(
            rls_url.replace("postgresql+asyncpg://", "postgresql://", 1)
        )
        try:
            assert await raw_conn.fetch("SELECT id FROM connections") == []
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await raw_conn.execute(
                    """
                    INSERT INTO policies (id, policy_key, name, policy_type)
                    VALUES ('pol_unscoped', 'pk_unscoped', 'Unscoped', 'DISCONNECT')
                    """
                )
        finally:
            await raw_conn.close()

        # 5. Per-tenant binding WRITE_FENCED / EXPORTING / SUSPENDED rules
        ep_a = await topology_repo.get_tenant_shard_endpoint(
            tenant_id="tenant-a", app_slug="platform"
        )
        assert ep_a is not None and ep_a.status is DatabaseShardStatus.ACTIVE

        async with router.control_plane_provider.transaction() as cp:
            await cp.execute(
                text(
                    """
                    INSERT INTO control_tenant_shards (tenant_id, app_slug, shard_id, status, created_at_utc, updated_at_utc)
                    VALUES ('tenant-a', 'platform', 'shard-primary', :status, now(), now())
                    """
                ),
                {"status": DatabaseShardStatus.WRITE_FENCED.value},
            )
            await cp.execute(
                text(
                    """
                    UPDATE control_tenants SET status = :status
                    WHERE tenant_id = 'tenant-b' AND app_slug = 'platform'
                    """
                ),
                {"status": TenantDirectoryStatus.EXPORTING.value},
            )

        fenced_a = await topology_repo.get_tenant_shard_endpoint(
            tenant_id="tenant-a", app_slug="platform"
        )
        assert fenced_a is not None and fenced_a.status is DatabaseShardStatus.WRITE_FENCED
        exporting_b = await topology_repo.get_tenant_shard_endpoint(
            tenant_id="tenant-b", app_slug="platform"
        )
        assert exporting_b is not None and exporting_b.status is DatabaseShardStatus.WRITE_FENCED

        async with router.control_plane_provider.transaction() as cp:
            await cp.execute(
                text(
                    """
                    UPDATE control_tenants SET status = :status
                    WHERE tenant_id = 'tenant-b' AND app_slug = 'platform'
                    """
                ),
                {"status": TenantDirectoryStatus.SUSPENDED.value},
            )
        assert (
            await topology_repo.get_tenant_shard_endpoint(tenant_id="tenant-b", app_slug="platform")
            is None
        )
    finally:
        await router.close_all()
