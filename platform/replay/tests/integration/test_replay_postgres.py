"""Narrow integration tests for SqlAlchemyReplayLedgerRepository against real PostgreSQL 16."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from integrena_database import DatabaseProvider
from integrena_replay import (
    ExecuteReplayCommandDTO,
    ReplayStage,
    ReplayStatus,
    SqlAlchemyReplayLedgerRepository,
    UniversalReplayCoordinator,
)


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
async def test_replay_ledger_repository_handles_unsupported_stage_lookup(
    db_session: AsyncSession,
) -> None:
    ledger_repo = SqlAlchemyReplayLedgerRepository(db_session)
    coordinator = UniversalReplayCoordinator(ledger_repo)
    assert (
        await coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id="ig_bat_pg",
                target_stage=ReplayStage.STAGE_2_QUARANTINE,
                actor="ops@utility.com",
                reason="Postgres narrow integration verification",
                idempotency_key="pg-idem-1",
            )
        )
    ).unwrap_err().code == "UNSUPPORTED_REPLAY_STAGE"
    assert await ledger_repo.get_by_idempotency_key("pg-idem-1") is None
    await ledger_repo.mark_status("missing_id", status=ReplayStatus.FAILED)
