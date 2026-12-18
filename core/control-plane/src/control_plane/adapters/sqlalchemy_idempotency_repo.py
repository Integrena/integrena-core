"""SQLAlchemy repository adapter for ``control_idempotency_keys``."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters._mappers import idem_to_domain, save_idempotency_in_session
from control_plane.adapters.models import ControlIdempotencyKeyRecord
from control_plane.domain import IdempotencyRecord
from control_plane.ports import IdempotencyRepositoryPort
from database import SessionProviderPort, run_db_read, run_db_write_result
from seedwork import DomainError, Result


class SqlAlchemyIdempotencyRepository(IdempotencyRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_idempotency_keys``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def get(
        self, *, scope_key: str, operation: str, idempotency_key: str
    ) -> IdempotencyRecord | None:
        async def _op(session: AsyncSession) -> IdempotencyRecord | None:
            row = await session.get(
                ControlIdempotencyKeyRecord, (scope_key, operation, idempotency_key)
            )
            return idem_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def save(self, record: IdempotencyRecord) -> Result[IdempotencyRecord, DomainError]:
        async def _op(session: AsyncSession) -> Result[IdempotencyRecord, DomainError]:
            return await save_idempotency_in_session(session, record)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyIdempotencyRepository"]
