"""Explicit SQLAlchemy Data Mapper adapter for ``control_users`` + transactional outbox."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    DuplicateEntityError,
    SessionProviderPort,
    intercept_db_errors,
    run_db_read,
    run_db_write_result,
)
from identity.adapters._mappers import build_identity_outbox_record, user_to_domain
from identity.adapters.models import ControlUserRecord
from identity.domain import UserIdentity
from identity.ports import UserDirectoryRepositoryPort
from seedwork import ConflictError, DomainError, Result


async def save_user_in_session(
    session: AsyncSession, user: UserIdentity
) -> Result[UserIdentity, DomainError]:
    """Persist ``UserIdentity`` + drain its domain events into ``control_identity_outbox_events``."""
    try:
        async with intercept_db_errors():
            existing = await session.get(ControlUserRecord, user.id)
            if existing is None:
                session.add(
                    ControlUserRecord(
                        id=user.id,
                        email=user.email,
                        display_name=user.display_name,
                        status=user.status.value,
                        created_at_utc=user.created_at_utc,
                        updated_at_utc=user.updated_at_utc,
                    )
                )
            else:
                existing.email = user.email
                existing.display_name = user.display_name
                existing.status = user.status.value
                existing.updated_at_utc = user.updated_at_utc
            for ev in user.pull_domain_events():
                session.add(build_identity_outbox_record(ev))
            await session.flush()
    except DuplicateEntityError as exc:
        return Result.fail(ConflictError(code="USER_EMAIL_CONFLICT", message=str(exc)))
    return Result.ok(user)


class SqlAlchemyUserDirectoryRepository(UserDirectoryRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_users``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def get_by_id(self, user_id: str) -> UserIdentity | None:
        clean_id = user_id.strip()
        if not clean_id:
            return None

        async def _op(session: AsyncSession) -> UserIdentity | None:
            row = await session.get(ControlUserRecord, clean_id)
            return user_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def find_by_email(self, email: str) -> UserIdentity | None:
        clean_email = email.strip().lower()
        if not clean_email:
            return None

        async def _op(session: AsyncSession) -> UserIdentity | None:
            stmt = select(ControlUserRecord).where(ControlUserRecord.email == clean_email)
            row = (await session.execute(stmt)).scalar_one_or_none()
            return user_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def save(self, user: UserIdentity) -> Result[UserIdentity, DomainError]:
        return await run_db_write_result(self._db, lambda s: save_user_in_session(s, user))


__all__ = ["SqlAlchemyUserDirectoryRepository", "save_user_in_session"]
