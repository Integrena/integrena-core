"""Ephemeral PG16 multi-DB cluster fixture for sample_saas dedicated + MT RLS tests."""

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
import pytest_asyncio

from database.utils import normalize_to_asyncpg

_REPO_ROOT = Path(__file__).resolve().parents[5]


def replace_db(dsn: str, db_name: str, *, role: tuple[str, str] | None = None) -> str:
    parsed = urlsplit(normalize_to_asyncpg(dsn))
    if role is not None:
        host_part = parsed.hostname or "localhost"
        port_part = f":{parsed.port}" if parsed.port else ""
        netloc = f"{role[0]}:{role[1]}@{host_part}{port_part}"
    else:
        netloc = parsed.netloc
    return urlunsplit((parsed.scheme, netloc, f"/{db_name}", parsed.query, parsed.fragment))


async def run_migrate(env_vars: dict[str, str], *args: str) -> None:
    proc = await asyncio.to_thread(
        lambda: subprocess.run(
            [sys.executable, "-m", "runtime.migrate", *args],
            cwd=str(_REPO_ROOT),
            env=env_vars,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    )
    assert proc.returncode == 0, f"Alembic failed ({args}):\n{proc.stdout}\n{proc.stderr}"


@pytest_asyncio.fixture
async def pg_cluster_dbs() -> AsyncIterator[dict[str, str]]:
    """Provision dedicated, control-plane, pooled-shard, and enterprise-shard PG16 DBs."""
    base_url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    suffix = secrets.token_hex(4)
    ded_db = f"test_saas_ded_{suffix}"
    cp_db = f"test_saas_cp_{suffix}"
    pool_db = f"test_saas_pool_{suffix}"
    ent_db = f"test_saas_ent_{suffix}"
    rls_role = f"saas_rls_user_{suffix}"
    rls_pass = "saas_rls_secret_123"

    raw_admin = normalize_to_asyncpg(base_url).replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(raw_admin)
    try:
        for db in (ded_db, cp_db, pool_db, ent_db):
            await conn.execute(f'CREATE DATABASE "{db}"')
        await conn.execute(
            f"CREATE ROLE \"{rls_role}\" LOGIN PASSWORD '{rls_pass}' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE"
        )
    finally:
        await conn.close()

    ded_dsn = replace_db(base_url, ded_db)
    cp_dsn = replace_db(base_url, cp_db)
    pool_admin_dsn = replace_db(base_url, pool_db)
    ent_admin_dsn = replace_db(base_url, ent_db)

    try:
        await run_migrate(
            {
                **os.environ,
                "INTEGRENA_ENV": "local",
                "INTEGRENA_TENANCY_MODE": "dedicated",
                "INTEGRENA_DATABASE_URL": ded_dsn,
                "INTEGRENA_ENABLED_MODULES": "sample_saas",
            },
            "upgrade",
            "heads",
        )
        await run_migrate(
            {
                **os.environ,
                "INTEGRENA_ENV": "local",
                "INTEGRENA_TENANCY_MODE": "multi_tenant",
                "INTEGRENA_DATABASE_URL": cp_dsn,
                "INTEGRENA_CONTROL_PLANE_DATABASE_URL": cp_dsn,
                "INTEGRENA_ENABLED_MODULES": "",
            },
            "--mt-scope",
            "control-plane",
            "upgrade",
            "heads",
        )
        for shard_admin in (pool_admin_dsn, ent_admin_dsn):
            await run_migrate(
                {
                    **os.environ,
                    "INTEGRENA_ENV": "local",
                    "INTEGRENA_TENANCY_MODE": "multi_tenant",
                    "INTEGRENA_DATABASE_URL": shard_admin,
                    "INTEGRENA_CONTROL_PLANE_DATABASE_URL": cp_dsn,
                    "INTEGRENA_ENABLED_MODULES": "sample_saas",
                },
                "--mt-scope",
                "data-plane",
                "upgrade",
                "heads",
            )
            shard_conn = await asyncpg.connect(
                shard_admin.replace("postgresql+asyncpg://", "postgresql://", 1)
            )
            try:
                await shard_conn.execute(f'GRANT USAGE ON SCHEMA public TO "{rls_role}"')
                await shard_conn.execute(
                    f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "{rls_role}"'
                )
            finally:
                await shard_conn.close()

        yield {
            "ded": ded_dsn,
            "cp": cp_dsn,
            "pool_admin": pool_admin_dsn,
            "pool_rls": replace_db(base_url, pool_db, role=(rls_role, rls_pass)),
            "ent_rls": replace_db(base_url, ent_db, role=(rls_role, rls_pass)),
        }
    finally:
        cleanup = await asyncpg.connect(raw_admin)
        try:
            for db in (ded_db, cp_db, pool_db, ent_db):
                await cleanup.execute(
                    f"""
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = '{db}' AND pid <> pg_backend_pid()
                    """
                )
                await cleanup.execute(f'DROP DATABASE IF EXISTS "{db}"')
            await cleanup.execute(f'DROP ROLE IF EXISTS "{rls_role}"')
        finally:
            await cleanup.close()


__all__ = ["pg_cluster_dbs", "replace_db", "run_migrate"]
