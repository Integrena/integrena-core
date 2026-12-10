"""Domain-agnostic PostgreSQL 16 narrow integration tests for SqlAlchemyBulkRecordIngestor."""

from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider, SqlAlchemyBulkRecordIngestor


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    """Yield an AsyncSession wrapped in a rolled-back outer transaction + SAVEPOINT."""
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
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
    finally:
        await provider.close()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bulk_ingestor_copies_into_pg_temp_table(db_session: AsyncSession) -> None:
    await db_session.execute(
        text(
            "CREATE TEMP TABLE _bulk_direct_test "
            "(id TEXT PRIMARY KEY, label TEXT NOT NULL) ON COMMIT DROP"
        )
    )
    ingestor = SqlAlchemyBulkRecordIngestor(db_session)
    inserted = await ingestor.ingest_batch(
        table_name="_bulk_direct_test",
        columns=["id", "label"],
        records=[("row-1", "alpha"), ("row-2", "beta")],
        schema_name="pg_temp",
    )
    assert inserted == 2
    rows = (
        await db_session.execute(text("SELECT id, label FROM _bulk_direct_test ORDER BY id"))
    ).all()
    assert rows == [("row-1", "alpha"), ("row-2", "beta")]


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bulk_ingestor_deduplicates_staged_rows_on_conflict(
    db_session: AsyncSession,
) -> None:
    table_name = f"_bulk_staging_test_{secrets.token_hex(4)}"
    await db_session.execute(
        text(f'CREATE TABLE public."{table_name}" (id TEXT PRIMARY KEY, label TEXT NOT NULL)')
    )
    ingestor = SqlAlchemyBulkRecordIngestor(db_session)
    first = await ingestor.ingest_batch(
        table_name=table_name,
        columns=["id", "label"],
        records=[("dup-1", "first"), ("dup-2", "second")],
        schema_name="public",
    )
    assert first == 2
    second = await ingestor.ingest_batch(
        table_name=table_name,
        columns=["id", "label"],
        records=[("dup-1", "duplicate"), ("dup-3", "third")],
        schema_name="public",
    )
    assert second == 2
    rows = (
        await db_session.execute(text(f'SELECT id, label FROM public."{table_name}" ORDER BY id'))
    ).all()
    assert rows == [("dup-1", "first"), ("dup-2", "second"), ("dup-3", "third")]
