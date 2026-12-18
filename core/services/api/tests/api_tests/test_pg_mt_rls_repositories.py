"""Narrow PG16 integration tests running unmodified platform repositories under MT RLS."""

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
from sqlalchemy import text

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    DatabaseProviderConnectionRepository,
    PlatformConnectionCategory,
)
from database.utils import normalize_to_asyncpg
from notification import (
    AlertCategory,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationRecord,
    NotificationRoute,
    NotificationSeverity,
    SqlAlchemyNotificationUnitOfWork,
)
from seedwork import generate_id
from sharding.adapters.database_router import DatabaseRouter
from sharding.adapters.session_provider import TenantScopedSessionProvider
from sharding.adapters.sqlalchemy_topology import SqlAlchemyShardTopologyRepository
from sharding.application.tenant_shard_resolver import TenantShardResolver
from sharding.domain.constants import (
    DatabaseShardStatus,
    ShardRoutingStrategy,
    TenantDirectoryStatus,
)
from sharding.domain.context import TenantContext, bound_tenant_context
from webhooks import (
    DatabaseProviderWebhookEndpointRepository,
    VerificationStrategy,
    WebhookEndpoint,
)

_REPO_ROOT = Path(__file__).resolve().parents[5]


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
async def mt_pg_repos_env() -> AsyncIterator[tuple[str, str]]:
    admin_url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    suffix = secrets.token_hex(4)
    db_name = f"test_mt_repos_{suffix}"
    rls_role = f"mt_repos_user_{suffix}"
    rls_pass = "mt_repos_secret_123"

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
        proc = await asyncio.to_thread(
            lambda: subprocess.run(
                [sys.executable, "-m", "runtime.migrate", "upgrade", "heads"],
                cwd=str(_REPO_ROOT),
                env=mig_env,
                capture_output=True,
                text=True,
                check=False,
                timeout=60,
            )
        )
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

        yield ephemeral_admin_url, ephemeral_rls_url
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
@pytest.mark.asyncio
async def test_unmodified_repositories_under_mt_rls_and_session_rebinding(
    mt_pg_repos_env: tuple[str, str],
) -> None:
    admin_url, rls_url = mt_pg_repos_env
    router = DatabaseRouter(control_plane_db_url=admin_url)
    topology_repo = SqlAlchemyShardTopologyRepository(
        control_plane_db=router.control_plane_provider
    )
    resolver = TenantShardResolver(topology_repo=topology_repo, app_slug="platform")
    tenant_db = TenantScopedSessionProvider(resolver=resolver, router=router)
    now = datetime.now(UTC)

    try:
        async with router.control_plane_provider.transaction() as cp:
            await cp.execute(
                text(
                    """
                    INSERT INTO control_database_shards (id, name, writer_dsn, reader_dsn, routing_strategy, status, created_at_utc, updated_at_utc)
                    VALUES ('shard-1', 'Primary', :dsn, :dsn, :strat, :status, now(), now())
                    """
                ),
                {
                    "dsn": rls_url,
                    "strat": ShardRoutingStrategy.TENANT_REGISTRY.value,
                    "status": DatabaseShardStatus.ACTIVE.value,
                },
            )
            for tid in ("tenant-alpha", "tenant-beta"):
                await cp.execute(
                    text(
                        """
                        INSERT INTO control_tenants (tenant_id, app_slug, root_org_unit_id, shard_id, status, created_at_utc, updated_at_utc)
                        VALUES (:tid, 'platform', :org, 'shard-1', :status, now(), now())
                        """
                    ),
                    {
                        "tid": tid,
                        "org": f"org_{tid}",
                        "status": TenantDirectoryStatus.ACTIVE.value,
                    },
                )

        conn_repo = DatabaseProviderConnectionRepository(tenant_db)
        wh_repo = DatabaseProviderWebhookEndpointRepository(tenant_db)

        with bound_tenant_context(TenantContext(tenant_id="tenant-alpha", app_slug="platform")):
            conn_a = ConnectionSpec.create(
                slug="shared-erp",
                name="ERP Alpha",
                category=PlatformConnectionCategory.GENERIC,
                vendor="sap_isu",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://erp-alpha.test",
                auth_type=ConnectionAuthType.API_KEY,
                secret_ref="sec_alpha",
                now_utc=now,
            ).unwrap()
            assert (await conn_repo.save_connection(conn_a)).is_ok

            ep_a = WebhookEndpoint.create(
                endpoint_slug="erp-ingress",
                name="Alpha Ingress",
                verification_strategy=VerificationStrategy.HMAC_SHA256,
                primary_secret_ref="sec_wh_a",
                bound_connection_id=conn_a.id,
                now_utc=now,
            ).unwrap()
            assert (await wh_repo.save_endpoint(ep_a)).is_ok

            # Notification route + delivery ON DELETE SET NULL (route_id) parity
            route_id = generate_id("ntf_rt")
            rec_id = generate_id("ntf")
            del_id = generate_id("ntf_dlv")
            async with SqlAlchemyNotificationUnitOfWork(tenant_db) as uow:
                await uow.routes.upsert(
                    NotificationRoute(
                        id=route_id,
                        name="Ops Route",
                        event_type="sync.failed",
                        channel=NotificationChannel.WEBHOOK,
                        min_severity=NotificationSeverity.WARNING,
                        target_audiences=("ops",),
                        endpoint_url="https://ops.example.com/hook",
                        created_at=now,
                        updated_at=now,
                    )
                )
                await uow.records.insert_if_absent(
                    NotificationRecord(
                        id=rec_id,
                        event_type="sync.failed",
                        category=AlertCategory.SYSTEM,
                        severity=NotificationSeverity.WARNING,
                        title="Sync failed",
                        body="Sample body",
                        dedup_key="dedup-alpha",
                        idempotency_key=f"idem-{rec_id}",
                        source_service="api",
                        correlation_id=None,
                        deep_link_path=None,
                        payload={},
                        target_audiences=("ops",),
                        recipient_subject=None,
                        suppressed_count=0,
                        created_at=now,
                    )
                )
                await uow.deliveries.insert(
                    NotificationDelivery(
                        id=del_id,
                        notification_id=rec_id,
                        route_id=route_id,
                        route_name="Ops Route",
                        channel=NotificationChannel.WEBHOOK,
                        status=DeliveryStatus.PENDING,
                        attempt_count=0,
                        http_status=None,
                        error_code=None,
                        error_message=None,
                        external_message_id=None,
                        last_attempt_at=None,
                        delivered_at=None,
                        created_at=now,
                    )
                )
                await uow.commit()

            # Exercise TenantScopedSessionProvider.session() across TWO sequential transactions
            async with tenant_db.session() as s:
                async with s.begin():
                    await s.execute(
                        text("DELETE FROM notification_routes WHERE id = :rid"),
                        {"rid": route_id},
                    )
                async with s.begin():
                    setting = (
                        await s.execute(text("SELECT current_setting('app.tenant_id', true)"))
                    ).scalar_one()
                    assert setting == "tenant-alpha"
                    saved_delivery = (
                        await s.execute(
                            text(
                                "SELECT tenant_id, route_id FROM notification_deliveries WHERE id = :did"
                            ),
                            {"did": del_id},
                        )
                    ).one()
                    assert saved_delivery == ("tenant-alpha", None)

        with bound_tenant_context(TenantContext(tenant_id="tenant-beta", app_slug="platform")):
            conn_b = ConnectionSpec.create(
                slug="shared-erp",
                name="ERP Beta",
                category=PlatformConnectionCategory.GENERIC,
                vendor="sap_isu",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://erp-beta.test",
                auth_type=ConnectionAuthType.API_KEY,
                secret_ref="sec_beta",
                now_utc=now,
            ).unwrap()
            assert (await conn_repo.save_connection(conn_b)).is_ok
            beta_conns = await conn_repo.list_connections()
            assert [c.slug for c in beta_conns] == ["shared-erp"]
            assert beta_conns[0].id == conn_b.id
            assert await wh_repo.list_endpoints() == ()
    finally:
        await router.close_all()
