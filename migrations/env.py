"""Async Alembic environment composing all Utility Cell ORM tables onto database.Base."""

from __future__ import annotations

import asyncio
import os

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

# Register all platform + domain ORM tables onto database.Base.metadata before migration inspection.
import audit.models  # noqa: F401  # Registers audit_log & raw_event_audit on Base.metadata
import connections.models  # noqa: F401  # Registers connections, entities, sync_runs & oauth tokens on Base.metadata
import delivery_ledger.models  # noqa: F401  # Registers delivery_ledger on Base.metadata
import energy_store.models  # noqa: F401  # Registers Energy vertical tables on Base.metadata
import entity_map.models  # noqa: F401  # Registers global_entity_map on Base.metadata
import notification.models  # noqa: F401  # Registers 7 platform Notification tables on Base.metadata
import policies.models  # noqa: F401  # Registers generic platform policies table on Base.metadata
import replay.models  # noqa: F401  # Registers replay_ledger on Base.metadata
import strace.models  # noqa: F401  # Registers trace_events on Base.metadata
import webhooks.models  # noqa: F401  # Registers webhook_endpoints & routes on Base.metadata
from database.base import Base
from database.utils import is_postgres_dsn, normalize_to_asyncpg

config = context.config
target_metadata = Base.metadata


def _resolve_database_url() -> str:
    raw = os.environ.get("INTEGRENA_DATABASE_URL", "").strip()
    if not raw or not is_postgres_dsn(raw):
        raise ValueError("INTEGRENA_DATABASE_URL must be set to a valid PostgreSQL DSN.")
    return normalize_to_asyncpg(raw)


def run_migrations_offline() -> None:
    raw = os.environ.get("INTEGRENA_DATABASE_URL", "").strip()
    if raw:
        url: str | None = _resolve_database_url()
    else:
        configured = (config.get_main_option("sqlalchemy.url") or "").strip()
        url = (
            normalize_to_asyncpg(configured) if configured and is_postgres_dsn(configured) else None
        )
    if url is not None:
        context.configure(
            url=url,
            target_metadata=target_metadata,
            literal_binds=True,
            dialect_opts={"paramstyle": "named"},
        )
    else:
        context.configure(
            dialect_name="postgresql",
            target_metadata=target_metadata,
            literal_binds=True,
            dialect_opts={"paramstyle": "named"},
        )
    with context.begin_transaction():
        context.run_migrations()


def _do_run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    section = config.get_section(config.config_ini_section, {})
    section["sqlalchemy.url"] = _resolve_database_url()
    connectable = async_engine_from_config(
        section,
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    try:
        async with connectable.connect() as connection:
            await connection.run_sync(_do_run_migrations)
    finally:
        await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
