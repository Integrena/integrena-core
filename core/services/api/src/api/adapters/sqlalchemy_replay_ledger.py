"""Request-scoped SQLAlchemy ReplayLedgerRepositoryPort adapter backed by DatabaseProvider."""

from __future__ import annotations

from database import SessionProviderPort
from replay import (
    ReplayAuditRecord,
    ReplayLedgerRepositoryPort,
    ReplayStatus,
    SqlAlchemyReplayLedgerRepository,
)
from seedwork import DomainError, Result


class DatabaseProviderReplayLedgerAdapter(ReplayLedgerRepositoryPort):
    """Concurrency-safe ReplayLedgerRepositoryPort opening a fresh AsyncSession per operation."""

    def __init__(self, *, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyReplayLedgerRepository(session).get_by_idempotency_key(
                idempotency_key
            )

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]:
        async with self._db_provider.session() as session:
            res = await SqlAlchemyReplayLedgerRepository(session).create_record(record)
            if res.is_err:
                await session.rollback()
                return res
            await session.commit()
            return res

    async def mark_status(
        self,
        replay_id: str,
        *,
        status: ReplayStatus,
        error_message: str | None = None,
    ) -> None:
        async with self._db_provider.session() as session:
            await SqlAlchemyReplayLedgerRepository(session).mark_status(
                replay_id, status=status, error_message=error_message
            )
            await session.commit()
