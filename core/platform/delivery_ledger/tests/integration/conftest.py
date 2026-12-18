"""Nested-SAVEPOINT PostgreSQL session & DatabaseProvider fixtures for platform/delivery_ledger tests."""

from __future__ import annotations

import contextlib
import os
from collections.abc import AsyncIterator

import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from database import DatabaseProvider


class _SavepointDatabaseProvider(DatabaseProvider):
    """DatabaseProvider bound to a single rolled-back outer connection using nested SAVEPOINTs."""

    def __init__(self, engine: AsyncEngine, connection: AsyncConnection) -> None:
        super().__init__(engine)
        self._connection = connection

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        async with AsyncSession(
            bind=self._connection,
            expire_on_commit=False,
            join_transaction_mode="create_savepoint",
        ) as session:
            yield session


@pytest_asyncio.fixture
async def db_provider() -> AsyncIterator[DatabaseProvider]:
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        yield provider
    finally:
        await provider.close()


@pytest_asyncio.fixture
async def db_session(db_provider: DatabaseProvider) -> AsyncIterator[AsyncSession]:
    """Yield an AsyncSession wrapped in a rolled-back outer transaction + SAVEPOINT."""
    async with db_provider.engine.connect() as connection:
        outer_tx = await connection.begin()
        session = AsyncSession(
            bind=connection,
            expire_on_commit=False,
            join_transaction_mode="create_savepoint",
        )
        try:
            yield session
        finally:
            await session.close()
            await outer_tx.rollback()


@pytest_asyncio.fixture
async def savepoint_db_provider(db_provider: DatabaseProvider) -> AsyncIterator[DatabaseProvider]:
    """Yield a DatabaseProvider whose per-operation sessions roll back atomically via SAVEPOINT."""
    async with db_provider.engine.connect() as connection:
        outer_tx = await connection.begin()
        scoped = _SavepointDatabaseProvider(db_provider.engine, connection)
        try:
            yield scoped
        finally:
            await outer_tx.rollback()
