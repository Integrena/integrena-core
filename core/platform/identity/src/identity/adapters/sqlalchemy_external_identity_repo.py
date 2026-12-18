"""Explicit SQLAlchemy Data Mapper adapter for ``control_external_identities``."""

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
from identity.adapters._mappers import link_to_domain
from identity.adapters.models import ControlExternalIdentityRecord
from identity.domain import ExternalIdentityLink
from identity.ports import ExternalIdentityRepositoryPort
from seedwork import ConflictError, DomainError, Result


async def save_link_in_session(
    session: AsyncSession, link: ExternalIdentityLink
) -> Result[ExternalIdentityLink, DomainError]:
    try:
        async with intercept_db_errors():
            session.add(
                ControlExternalIdentityRecord(
                    id=link.id,
                    user_id=link.user_id,
                    idp_issuer=link.idp_issuer,
                    idp_subject=link.idp_subject,
                    idp_realm_name=link.idp_realm_name,
                    created_at_utc=link.created_at_utc,
                )
            )
            await session.flush()
    except DuplicateEntityError as exc:
        return Result.fail(ConflictError(code="EXTERNAL_IDENTITY_CONFLICT", message=str(exc)))
    return Result.ok(link)


class SqlAlchemyExternalIdentityRepository(ExternalIdentityRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_external_identities``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def find_by_issuer_and_subject(
        self, *, idp_issuer: str, idp_subject: str
    ) -> ExternalIdentityLink | None:
        clean_issuer = idp_issuer.strip().rstrip("/")
        clean_subject = idp_subject.strip()
        if not clean_issuer or not clean_subject:
            return None

        async def _op(session: AsyncSession) -> ExternalIdentityLink | None:
            stmt = select(ControlExternalIdentityRecord).where(
                ControlExternalIdentityRecord.idp_issuer == clean_issuer,
                ControlExternalIdentityRecord.idp_subject == clean_subject,
            )
            row = (await session.execute(stmt)).scalar_one_or_none()
            return link_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def list_for_user(self, user_id: str) -> tuple[ExternalIdentityLink, ...]:
        clean_id = user_id.strip()
        if not clean_id:
            return ()

        async def _op(session: AsyncSession) -> tuple[ExternalIdentityLink, ...]:
            stmt = (
                select(ControlExternalIdentityRecord)
                .where(ControlExternalIdentityRecord.user_id == clean_id)
                .order_by(ControlExternalIdentityRecord.created_at_utc.asc())
            )
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(link_to_domain(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def save_link(
        self, link: ExternalIdentityLink
    ) -> Result[ExternalIdentityLink, DomainError]:
        return await run_db_write_result(self._db, lambda s: save_link_in_session(s, link))


__all__ = ["SqlAlchemyExternalIdentityRepository", "save_link_in_session"]
