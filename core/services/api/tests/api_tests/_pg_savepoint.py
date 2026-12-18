"""Shared nested SAVEPOINT DatabaseProvider context manager for PostgreSQL integration tests."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from database import DatabaseProvider


class SavepointDatabaseProvider(DatabaseProvider):
    """DatabaseProvider bound to one outer PG transaction rolled back after each test."""

    def __init__(self, conn: AsyncConnection, *, engine_source: DatabaseProvider) -> None:
        self.engine = engine_source.engine
        self.session_factory = async_sessionmaker(
            bind=conn,
            expire_on_commit=False,
            class_=AsyncSession,
            join_transaction_mode="create_savepoint",
        )

    @contextlib.asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        async with self.session_factory() as session, session.begin_nested():
            yield session

    async def close(self) -> None:
        return None


@contextlib.asynccontextmanager
async def savepoint_db_provider(
    db_provider: DatabaseProvider,
) -> AsyncIterator[SavepointDatabaseProvider]:
    """Yield a SAVEPOINT-isolated ``DatabaseProvider`` whose outer transaction always rolls back."""
    async with db_provider.engine.connect() as conn:
        outer_tx = await conn.begin()
        try:
            yield SavepointDatabaseProvider(conn, engine_source=db_provider)
        finally:
            await outer_tx.rollback()


__all__ = ["SavepointDatabaseProvider", "savepoint_db_provider"]
