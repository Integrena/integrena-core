"""Async Alembic environment composing core platform + enabled module ORM tables onto database.Base."""

from __future__ import annotations

import asyncio
import os
from typing import Protocol, runtime_checkable

# Register all platform + domain ORM tables onto database.Base.metadata before migration inspection.
from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

import audit.models  # noqa: F401  # Registers audit_log & raw_event_audit on Base.metadata
import connections.models  # noqa: F401  # Registers connections, entities, sync_runs & oauth tokens on Base.metadata
import delivery_ledger.models  # noqa: F401  # Registers delivery_ledger on Base.metadata
import entity_map.models  # noqa: F401  # Registers global_entity_map on Base.metadata
import notification.models  # noqa: F401  # Registers 7 platform Notification tables on Base.metadata
import policies.models  # noqa: F401  # Registers generic platform policies table on Base.metadata
import replay.models  # noqa: F401  # Registers replay_ledger on Base.metadata
import strace.models  # noqa: F401  # Registers trace_events on Base.metadata
import webhooks.models  # noqa: F401  # Registers webhook_endpoints & routes on Base.metadata
from database.base import Base
from database.utils import is_postgres_dsn, normalize_to_asyncpg
from runtime import TenantTableOverlaySpec
from seedwork import CallableRef, resolve_callable_ref


@runtime_checkable
class _OverlayApplierProtocol(Protocol):
    def __call__(
        self,
        connection: Connection,
        specs: tuple[TenantTableOverlaySpec, ...],
    ) -> None: ...


config = context.config
target_metadata = Base.metadata


def _resolve_database_url() -> str:
    configured = (config.get_main_option("sqlalchemy.url") or "").strip()
    if configured:
        if not is_postgres_dsn(configured):
            raise ValueError("Configured sqlalchemy.url must be a valid PostgreSQL DSN.")
        return normalize_to_asyncpg(configured)
    raw = os.environ.get("INTEGRENA_DATABASE_URL", "").strip()
    if not raw or not is_postgres_dsn(raw):
        raise ValueError("INTEGRENA_DATABASE_URL must be set to a valid PostgreSQL DSN.")
    return normalize_to_asyncpg(raw)


def run_migrations_offline() -> None:
    configured = (config.get_main_option("sqlalchemy.url") or "").strip()
    raw = os.environ.get("INTEGRENA_DATABASE_URL", "").strip()
    url: str | None = (
        _resolve_database_url() if (configured and is_postgres_dsn(configured)) or raw else None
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
        if not config.attributes.get("apply_module_tenant_overlays", False):
            return
        overlay_specs = config.attributes.get("module_tenant_overlay_specs")
        overlay_factory = config.attributes.get("module_tenant_overlay_factory")
        if (
            isinstance(overlay_specs, tuple)
            and overlay_specs
            and isinstance(overlay_factory, CallableRef)
        ):
            fn_res = resolve_callable_ref(overlay_factory)
            if fn_res.is_err:
                raise RuntimeError(
                    f"Failed to resolve module_tenant_overlay_factory: {fn_res.unwrap_err().message}"
                )
            fn_obj: object = fn_res.unwrap()
            if not isinstance(fn_obj, _OverlayApplierProtocol):
                raise TypeError(
                    f"Resolved module_tenant_overlay_factory is not callable: {type(fn_obj).__name__}"
                )
            typed_specs: tuple[TenantTableOverlaySpec, ...] = tuple(
                s for s in overlay_specs if isinstance(s, TenantTableOverlaySpec)
            )
            if typed_specs:
                fn_obj(connection, typed_specs)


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
