"""Narrow integration tests for SqlAlchemyTraceRepository against real PostgreSQL 16."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from integrena_database import DatabaseProvider
from integrena_strace import SqlAlchemyTraceRepository, TraceEvent


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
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
async def test_trace_repository_persists_multi_hop_lineage(
    db_session: AsyncSession,
) -> None:
    trace_repo = SqlAlchemyTraceRepository(db_session)
    root_evt = TraceEvent(
        id="ig_tev_pg_1",
        trace_id="ig_trc_root",
        correlation_id="MTR-PG-1",
        event_type="FAILED",
        actor="ami_worker",
    )
    replay_evt = TraceEvent(
        id="ig_tev_pg_2",
        trace_id="ig_trc_r1",
        parent_trace_id="ig_trc_root",
        original_trace_id="ig_trc_root",
        correlation_id="MTR-PG-1",
        event_type="COMPLETED",
        actor="replay_worker",
    )
    await trace_repo.save_all_trace_events([root_evt, replay_evt])

    lineage = await trace_repo.get_trace_lineage("ig_trc_r1")
    assert {item.trace_id for item in lineage} == {"ig_trc_root", "ig_trc_r1"}
