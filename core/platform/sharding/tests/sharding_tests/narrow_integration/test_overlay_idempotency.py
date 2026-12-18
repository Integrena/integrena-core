"""In-process narrow integration tests verifying idempotent PG16 overlay re-execution."""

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

from database import DatabaseProvider
from database.utils import normalize_to_asyncpg
from runtime.manifest import (
    CompositeFkOverlaySpec,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)
from sharding.migrations._ddl_primitives import (
    disable_tenant_rls_on_table,
    unscope_partial_index,
    unscope_unique_constraint,
)
from sharding.migrations.tenant_overlay import (
    apply_module_tenant_overlays,
    enable_tenant_rls_on_table,
)

_REPO_ROOT = Path(__file__).resolve().parents[6]


def _replace_db_name(dsn: str, db_name: str) -> str:
    parsed = urlsplit(normalize_to_asyncpg(dsn))
    return urlunsplit((parsed.scheme, parsed.netloc, f"/{db_name}", parsed.query, parsed.fragment))


@pytest_asyncio.fixture
async def overlay_pg_db() -> AsyncIterator[str]:
    base_url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    db_name = f"test_overlay_idem_{secrets.token_hex(4)}"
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
                    "data-plane",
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
        assert proc.returncode == 0, f"Alembic upgrade failed:\n{proc.stdout}\n{proc.stderr}"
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
async def test_pg16_tenant_overlay_reexecution_is_idempotent(overlay_pg_db: str) -> None:
    provider = DatabaseProvider.from_url(overlay_pg_db)
    try:
        async with provider.engine.begin() as conn:
            await conn.run_sync(
                lambda sync_c: enable_tenant_rls_on_table("connections", connection=sync_c)
            )
            await conn.execute(
                text(
                    """
                    CREATE TABLE IF NOT EXISTS demo_overlay_parent (
                        id varchar(128) PRIMARY KEY
                    )
                    """
                )
            )
            await conn.execute(
                text(
                    """
                    CREATE TABLE IF NOT EXISTS demo_overlay_items (
                        id varchar(128) PRIMARY KEY,
                        parent_id varchar(128) NOT NULL REFERENCES demo_overlay_parent(id) ON DELETE CASCADE,
                        slug varchar(64) NOT NULL,
                        status varchar(32) NOT NULL DEFAULT 'active',
                        CONSTRAINT uq_demo_overlay_items_slug UNIQUE (slug)
                    )
                    """
                )
            )
            await conn.execute(
                text(
                    """
                    CREATE UNIQUE INDEX IF NOT EXISTS ix_demo_overlay_items_active_slug
                        ON demo_overlay_items (slug) WHERE status = 'active'
                    """
                )
            )
            parent_spec = TenantTableOverlaySpec(table_name="demo_overlay_parent")
            child_spec = TenantTableOverlaySpec(
                table_name="demo_overlay_items",
                unique_constraints=(
                    ScopedUniqueOverlaySpec(
                        table="demo_overlay_items",
                        constraint_name="uq_demo_overlay_items_slug",
                        columns=("slug",),
                    ),
                ),
                partial_unique_indexes=(
                    ScopedPartialIndexOverlaySpec(
                        table="demo_overlay_items",
                        index_name="ix_demo_overlay_items_active_slug",
                        columns=("slug",),
                        where_sql="status = 'active'",
                    ),
                ),
                composite_foreign_keys=(
                    CompositeFkOverlaySpec(
                        table="demo_overlay_items",
                        fk_column="parent_id",
                        parent_table="demo_overlay_parent",
                        parent_column="id",
                        composite_name="fk_demo_items_parent_tenant",
                        on_delete_sql="CASCADE",
                    ),
                ),
            )
            specs = (parent_spec, child_spec)
            await conn.run_sync(lambda sync_c: apply_module_tenant_overlays(sync_c, specs))
            await conn.run_sync(lambda sync_c: apply_module_tenant_overlays(sync_c, specs))
            await conn.run_sync(
                lambda sync_c: unscope_partial_index(
                    "demo_overlay_items",
                    "ix_demo_overlay_items_active_slug",
                    ("slug",),
                    "status = 'active'",
                    connection=sync_c,
                )
            )
            await conn.run_sync(
                lambda sync_c: unscope_unique_constraint(
                    "demo_overlay_items",
                    "uq_demo_overlay_items_slug",
                    ("slug",),
                    connection=sync_c,
                )
            )
            await conn.run_sync(
                lambda sync_c: disable_tenant_rls_on_table("demo_overlay_items", connection=sync_c)
            )

        # Verify platform overlay revert (`downgrade platform_0001`) + re-upgrade round-trips cleanly.
        mig_env = {
            **os.environ,
            "INTEGRENA_ENV": "local",
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
            "INTEGRENA_DATABASE_URL": overlay_pg_db,
            "INTEGRENA_CONTROL_PLANE_DATABASE_URL": overlay_pg_db,
            "INTEGRENA_ENABLED_MODULES": "",
        }
        down_proc = await asyncio.to_thread(
            lambda: subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "runtime.migrate",
                    "--mt-scope",
                    "data-plane",
                    "downgrade",
                    "platform_0001",
                ],
                cwd=str(_REPO_ROOT),
                env=mig_env,
                capture_output=True,
                text=True,
                check=False,
                timeout=60,
            )
        )
        assert down_proc.returncode == 0, (
            f"Alembic downgrade failed:\n{down_proc.stdout}\n{down_proc.stderr}"
        )
        up_proc = await asyncio.to_thread(
            lambda: subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "runtime.migrate",
                    "--mt-scope",
                    "data-plane",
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
        assert up_proc.returncode == 0, (
            f"Alembic re-upgrade failed:\n{up_proc.stdout}\n{up_proc.stderr}"
        )
    finally:
        await provider.close()
