"""Enterprise Database Provider (single-tenant deployment cell)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

import structlog
from sqlalchemy import exc, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from database.exceptions import DatabaseConfigurationError
from database.utils import is_postgres_dsn, normalize_to_asyncpg, redact_database_url

logger = structlog.get_logger(__name__)


def get_async_engine(
    url: str,
    pool_size: int = 10,
    max_overflow: int = 20,
    pool_pre_ping: bool = True,
    echo: bool = False,
    server_settings: dict[str, str] | None = None,
    statement_cache_size: int | None = None,
) -> AsyncEngine:
    """Create and configure a centralized SQLAlchemy AsyncEngine for PostgreSQL."""
    clean_url = url.strip() if url else ""
    if not clean_url:
        logger.error("database_url_validation_failed", reason="URL string is empty or unconfigured")
        raise DatabaseConfigurationError(
            "Cannot initialize database engine: database connection URL is empty or unconfigured."
        )
    safe_url = redact_database_url(clean_url)
    if not is_postgres_dsn(clean_url):
        logger.error("database_url_validation_failed", reason="Unsupported non-PostgreSQL DSN")
        raise DatabaseConfigurationError(
            "Integrena deployment cells require a PostgreSQL connection URL.",
            url=safe_url,
        )

    try:
        normalized_url = normalize_to_asyncpg(clean_url)
    except (exc.ArgumentError, ValueError) as norm_err:
        logger.error("database_url_normalization_failed", reason=str(norm_err))
        raise DatabaseConfigurationError(
            f"Failed to normalize database connection URL: {norm_err}",
            url=safe_url,
        ) from norm_err

    connect_args: dict[str, int | dict[str, str]] = {}
    if server_settings:
        connect_args["server_settings"] = server_settings
    if statement_cache_size is not None:
        connect_args["statement_cache_size"] = statement_cache_size

    try:
        engine = (
            create_async_engine(
                normalized_url,
                echo=echo,
                pool_pre_ping=pool_pre_ping,
                pool_size=pool_size,
                max_overflow=max_overflow,
                connect_args=connect_args,
            )
            if connect_args
            else create_async_engine(
                normalized_url,
                echo=echo,
                pool_pre_ping=pool_pre_ping,
                pool_size=pool_size,
                max_overflow=max_overflow,
            )
        )
    except (exc.ArgumentError, ValueError) as arg_err:
        logger.error("database_url_parse_failed", reason=str(arg_err))
        raise DatabaseConfigurationError(
            f"Failed to parse database connection URL: {arg_err}",
            url=safe_url,
        ) from arg_err

    logger.info(
        "database_engine_created",
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_pre_ping=pool_pre_ping,
        statement_cache_size=statement_cache_size,
    )
    return engine


class DatabaseProvider:
    """Centralized single-tenant PostgreSQL connection pool and AsyncSession factory."""

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self.session_factory = async_sessionmaker(
            self.engine,
            expire_on_commit=False,
            class_=AsyncSession,
        )

    @classmethod
    def from_url(
        cls,
        url: str,
        pool_size: int = 10,
        max_overflow: int = 20,
        pool_pre_ping: bool = True,
        echo: bool = False,
        server_settings: dict[str, str] | None = None,
        statement_cache_size: int | None = None,
    ) -> DatabaseProvider:
        engine = get_async_engine(
            url=url,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_pre_ping=pool_pre_ping,
            echo=echo,
            server_settings=server_settings,
            statement_cache_size=statement_cache_size,
        )
        return cls(engine=engine)

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        async with self.session_factory() as session:
            yield session

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        """Yield a single auto-committing ACID transaction (commits on exit, rolls back on error)."""
        async with self.session() as session, session.begin():
            yield session

    @contextlib.asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        """Yield a single REPEATABLE READ READ ONLY snapshot transaction."""
        async with self.session_factory() as session, session.begin():
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            yield session

    async def close(self) -> None:
        await self.engine.dispose()
        logger.info("database_engine_disposed")
