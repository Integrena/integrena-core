"""Narrow integration tests verifying Control Plane identity repositories on live PG16."""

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
from sqlalchemy import select

from database import DatabaseProvider
from database.utils import normalize_to_asyncpg
from identity.adapters import (
    ControlIdentityOutboxRecord,
    SqlAlchemyEmailDomainRouteRepository,
    SqlAlchemyExternalIdentityRepository,
    SqlAlchemyIdentityUnitOfWork,
    SqlAlchemyTrustedIssuerDirectory,
    SqlAlchemyUserDirectoryRepository,
)
from identity.domain import (
    EmailDomainRoute,
    ExternalIdentityLink,
    TrustedIssuerConfig,
    UserAccountStatus,
    UserIdentity,
    UserProvisionedJit,
)
from identity.manifest import build_control_migrations_manifest

_REPO_ROOT = Path(__file__).resolve().parents[6]


def _replace_db_name(dsn: str, db_name: str) -> str:
    parsed = urlsplit(normalize_to_asyncpg(dsn))
    return urlunsplit((parsed.scheme, parsed.netloc, f"/{db_name}", parsed.query, parsed.fragment))


@pytest_asyncio.fixture
async def cp_identity_pg_db() -> AsyncIterator[str]:
    """Create ephemeral PG16 database, run ``--mt-scope control-plane`` migrations, yield DSN."""
    base_url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    db_name = f"test_identity_cp_{secrets.token_hex(4)}"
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
async def test_pg16_identity_repositories_crud(
    cp_identity_pg_db: str,
) -> None:
    provider = DatabaseProvider.from_url(cp_identity_pg_db)
    users = SqlAlchemyUserDirectoryRepository(control_plane_db=provider)
    ext_repo = SqlAlchemyExternalIdentityRepository(control_plane_db=provider)
    route_repo = SqlAlchemyEmailDomainRouteRepository(control_plane_db=provider)
    issuer_repo = SqlAlchemyTrustedIssuerDirectory(control_plane_db=provider)

    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    try:
        user = UserIdentity.create(
            email="ada@integrena.com", display_name="Ada", now_utc=now
        ).unwrap()
        assert (await users.save(user)).is_ok
        loaded = await users.find_by_email("ADA@INTEGRENA.COM")
        assert loaded is not None and loaded.id == user.id

        dup_user = UserIdentity.create(
            email="ada@integrena.com", display_name="Dup", now_utc=now
        ).unwrap()
        dup_res = await users.save(dup_user)
        assert dup_res.is_err
        assert dup_res.unwrap_err().code == "USER_EMAIL_CONFLICT"

        assert loaded.set_status(UserAccountStatus.SUSPENDED, now_utc=now).is_ok
        assert (await users.save(loaded)).is_ok
        reloaded = await users.get_by_id(user.id)
        assert reloaded is not None and reloaded.status is UserAccountStatus.SUSPENDED

        link = ExternalIdentityLink.create(
            user_id=user.id,
            idp_issuer="https://idp.integrena.com",
            idp_subject="sub-ada",
            idp_realm_name="integrena-global",
            now_utc=now,
        ).unwrap()
        assert (await ext_repo.save_link(link)).is_ok
        assert (
            await ext_repo.find_by_issuer_and_subject(
                idp_issuer="https://idp.integrena.com", idp_subject="sub-ada"
            )
            is not None
        )
        assert (await ext_repo.save_link(link)).is_err

        route = EmailDomainRoute.create(
            domain="acme-energy.com",
            tenant_id="tnt_acme",
            idp_issuer="https://sso.acme-energy.com",
            idp_realm_name="org_acme",
            sso_enforced=True,
            verified_at_utc=now,
            now_utc=now,
        ).unwrap()
        assert (await route_repo.save(route)).is_ok
        assert (await route_repo.find_by_domain("acme-energy.com")) is not None

        issuer = TrustedIssuerConfig.create(
            issuer_url="https://idp.integrena.com",
            allowed_audiences=("integrena-api",),
            allowed_azp=("web-client",),
            now_utc=now,
        ).unwrap()
        assert (await issuer_repo.save(issuer)).is_ok
        active_issuers = await issuer_repo.list_active()
        assert len(active_issuers) == 1
        assert active_issuers[0].created_at_utc == now

        uow = SqlAlchemyIdentityUnitOfWork(control_plane_db=provider)
        jit_user = UserIdentity.create(
            email="uow-jit@integrena.com", display_name="UoW User", now_utc=now
        ).unwrap()
        jit_user.add_domain_event(
            UserProvisionedJit(
                event_type="identity.user_provisioned_jit",
                aggregate_id=jit_user.id,
                user_id=jit_user.id,
                email=jit_user.email,
                idp_issuer="https://idp.integrena.com",
                idp_subject="sub-uow",
                occurred_at_utc=now,
            )
        )
        jit_link = ExternalIdentityLink.create(
            user_id=jit_user.id,
            idp_issuer="https://idp.integrena.com",
            idp_subject="sub-uow",
            idp_realm_name="integrena-global",
            now_utc=now,
        ).unwrap()
        async with uow.begin() as tx:
            assert (await tx.users.save(jit_user)).is_ok
            assert (await tx.external_identities.save_link(jit_link)).is_ok
            await tx.commit()

        async with provider.session() as check_session:
            outbox_rows = (
                (await check_session.execute(select(ControlIdentityOutboxRecord))).scalars().all()
            )
        assert len(outbox_rows) >= 2

        rollback_user = UserIdentity.create(
            email="rollback@integrena.com", display_name="Rollback", now_utc=now
        ).unwrap()
        async with uow.begin() as tx:
            assert (await tx.users.save(rollback_user)).is_ok
            # Omit commit() to verify atomic rollback leaves user unpersisted.
        assert await users.find_by_email("rollback@integrena.com") is None

        manifest = build_control_migrations_manifest()
        assert manifest.name == "identity"
        assert manifest.migrations_dir.is_dir()
    finally:
        await provider.close()
