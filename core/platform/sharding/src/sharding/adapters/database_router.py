"""Bulkhead PostgreSQL DatabaseRouter with PgBouncer transaction safety and RLS GUCs."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Mapping

import structlog
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from database import DatabaseProvider, get_async_engine
from database.utils import pgbouncer_transaction_connect_args
from security import scrub_string_value
from sharding.ports.session_router_port import (
    TenantReadSessionRouterPort,
    TenantWriteSessionRouterPort,
)

logger = structlog.get_logger(__name__)


_CONTROL_PLANE_KEY = "control_plane"
_SESSION_TYPE_TENANT = "tenant"
_SESSION_TYPE_TENANT_READ = "tenant_read"


class DatabaseRouter(
    TenantWriteSessionRouterPort[AsyncSession],
    TenantReadSessionRouterPort[AsyncSession],
):
    """Per-`(shard_id, role)` bulkhead AsyncEngine router with parameterized PG RLS setup."""

    def __init__(
        self,
        *,
        control_plane_db_url: str,
        pool_size: int = 10,
        max_overflow: int = 20,
        shard_overrides: Mapping[str, str] | None = None,
        statement_cache_size: int | None = 0,
    ) -> None:
        self._control_plane_db_url = control_plane_db_url
        self._pool_size = pool_size
        self._max_overflow = max_overflow
        self._statement_cache_size = statement_cache_size
        self._shard_overrides = {k.strip().lower(): v for k, v in (shard_overrides or {}).items()}
        self._engines: dict[str, AsyncEngine] = {}
        self._session_factories: dict[str, async_sessionmaker[AsyncSession]] = {}
        self._engine_lock = asyncio.Lock()

        cp_engine = self._create_shard_engine(self._control_plane_db_url)
        self._engines[_CONTROL_PLANE_KEY] = cp_engine
        self._session_factories[_CONTROL_PLANE_KEY] = async_sessionmaker(
            cp_engine, class_=AsyncSession, expire_on_commit=False
        )
        self._control_plane_provider = DatabaseProvider(cp_engine)

    @property
    def control_plane_provider(self) -> DatabaseProvider:
        """Return SessionProviderPort-compatible DatabaseProvider bound to Control Plane DB."""
        return self._control_plane_provider

    def _resolve_dsn(self, default_dsn: str, *keys: str | None) -> str:
        for key in keys:
            if key:
                matched = self._shard_overrides.get(key.strip().lower())
                if matched:
                    return matched
        return default_dsn

    def _create_shard_engine(self, url: str) -> AsyncEngine:
        pgbouncer_args = pgbouncer_transaction_connect_args()
        server_settings = pgbouncer_args.get("server_settings")
        resolved_server_settings = (
            dict(server_settings) if isinstance(server_settings, dict) else None
        )
        return get_async_engine(
            url,
            pool_size=self._pool_size,
            max_overflow=self._max_overflow,
            pool_pre_ping=True,
            echo=False,
            server_settings=resolved_server_settings,
            statement_cache_size=self._statement_cache_size,
        )

    async def get_engine(self, db_key: str, url: str | None = None) -> AsyncEngine:
        """Retrieve or lazily provision a bulkhead AsyncEngine for ``db_key``."""
        if db_key not in self._engines:
            async with self._engine_lock:
                if db_key not in self._engines:
                    if not url:
                        raise ValueError(
                            f"Engine for '{db_key}' not initialized and no DSN passed."
                        )
                    self._engines[db_key] = self._create_shard_engine(url)
                    logger.info("database_shard_pool_created", db_key=db_key)
        return self._engines[db_key]

    async def _get_session_factory(
        self, db_key: str, url: str | None = None
    ) -> async_sessionmaker[AsyncSession]:
        factory = self._session_factories.get(db_key)
        if factory is not None:
            return factory
        engine = await self.get_engine(db_key, url)
        async with self._engine_lock:
            factory = self._session_factories.get(db_key)
            if factory is None:
                factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
                self._session_factories[db_key] = factory
            return factory

    @contextlib.asynccontextmanager
    async def tenant_session(
        self,
        *,
        tenant_id: str,
        shard_key: str,
        shard_url: str,
    ) -> AsyncIterator[AsyncSession]:
        """Yield a Primary Writer AsyncSession scoped to ``tenant_id`` via parameterized RLS GUC."""
        resolved_url = self._resolve_dsn(shard_url, shard_key)
        factory = await self._get_session_factory(shard_key, resolved_url)
        async with factory() as session:
            session.info["session_type"] = _SESSION_TYPE_TENANT
            session.info["tenant_id"] = tenant_id
            yield session

    @staticmethod
    async def bind_tenant_rls(session: AsyncSession, *, tenant_id: str) -> None:
        """Bind transaction-local ``app.tenant_id`` via parameterized ``set_config``."""
        await session.execute(
            text("SELECT set_config('app.tenant_id', :tenant_id, true)"),
            {"tenant_id": tenant_id},
        )

    @contextlib.asynccontextmanager
    async def tenant_read_session(
        self,
        *,
        tenant_id: str,
        pool_key: str,
        target_dsn: str,
    ) -> AsyncIterator[AsyncSession]:
        """Yield a REPEATABLE READ READ ONLY snapshot session bound safely before ``set_config``."""
        base_shard_key = pool_key.split(":", maxsplit=1)[0]
        resolved_url = self._resolve_dsn(target_dsn, pool_key, base_shard_key)
        factory = await self._get_session_factory(pool_key, resolved_url)
        async with factory() as session, session.begin():
            # SQLSTATE 25001 guard: isolation/read-only mode MUST execute before set_config().
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            await self.bind_tenant_rls(session, tenant_id=tenant_id)
            session.info["session_type"] = _SESSION_TYPE_TENANT_READ
            session.info["tenant_id"] = tenant_id
            yield session

    async def ping_control_plane(self) -> bool:
        """Execute tenant-free ``SELECT 1`` readiness check against Control Plane PostgreSQL."""
        try:
            async with self._control_plane_provider.session() as session:
                await session.execute(text("SELECT 1"))
            return True
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            logger.exception(
                "control_plane_readiness_ping_failed",
                error=scrub_string_value(str(exc)),
            )
            return False

    async def close_all(self) -> None:
        """Dispose all cached shard and Control Plane AsyncEngine pools."""
        async with self._engine_lock:
            for engine in self._engines.values():
                await engine.dispose()
            self._engines.clear()
            self._session_factories.clear()
            logger.info("database_router_pools_closed")
