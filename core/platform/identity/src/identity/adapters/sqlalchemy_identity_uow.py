"""Single-transaction SQLAlchemy Unit of Work for atomic Control Plane identity persistence."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import BaseSqlAlchemyUnitOfWork, SessionProviderPort
from identity.adapters._mappers import link_to_domain, user_to_domain
from identity.adapters.models import ControlExternalIdentityRecord, ControlUserRecord
from identity.adapters.sqlalchemy_external_identity_repo import save_link_in_session
from identity.adapters.sqlalchemy_user_directory_repo import save_user_in_session
from identity.domain import ExternalIdentityLink, UserIdentity
from identity.ports import (
    ExternalIdentityRepositoryPort,
    IdentityUnitOfWorkPort,
    IdentityUnitOfWorkScopePort,
    UserDirectoryRepositoryPort,
)
from seedwork import DomainError, Result


class SessionUserDirectoryRepository(UserDirectoryRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get_by_id(self, user_id: str) -> UserIdentity | None:
        row = await self._s.get(ControlUserRecord, user_id.strip())
        return user_to_domain(row) if row is not None else None

    async def find_by_email(self, email: str) -> UserIdentity | None:
        stmt = select(ControlUserRecord).where(ControlUserRecord.email == email.strip().lower())
        row = (await self._s.execute(stmt)).scalar_one_or_none()
        return user_to_domain(row) if row is not None else None

    async def save(self, user: UserIdentity) -> Result[UserIdentity, DomainError]:
        return await save_user_in_session(self._s, user)


class SessionExternalIdentityRepository(ExternalIdentityRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def find_by_issuer_and_subject(
        self, *, idp_issuer: str, idp_subject: str
    ) -> ExternalIdentityLink | None:
        stmt = select(ControlExternalIdentityRecord).where(
            ControlExternalIdentityRecord.idp_issuer == idp_issuer.strip().rstrip("/"),
            ControlExternalIdentityRecord.idp_subject == idp_subject.strip(),
        )
        row = (await self._s.execute(stmt)).scalar_one_or_none()
        return link_to_domain(row) if row is not None else None

    async def list_for_user(self, user_id: str) -> tuple[ExternalIdentityLink, ...]:
        stmt = (
            select(ControlExternalIdentityRecord)
            .where(ControlExternalIdentityRecord.user_id == user_id.strip())
            .order_by(ControlExternalIdentityRecord.created_at_utc.asc())
        )
        rows = (await self._s.execute(stmt)).scalars().all()
        return tuple(link_to_domain(r) for r in rows)

    async def save_link(
        self, link: ExternalIdentityLink
    ) -> Result[ExternalIdentityLink, DomainError]:
        return await save_link_in_session(self._s, link)


class _SqlAlchemyIdentityUowScope(IdentityUnitOfWorkScopePort):
    def __init__(self, uow: BaseSqlAlchemyUnitOfWork) -> None:
        self._uow = uow
        self._users = SessionUserDirectoryRepository(uow.session)
        self._ext = SessionExternalIdentityRepository(uow.session)

    @property
    def users(self) -> UserDirectoryRepositoryPort:
        return self._users

    @property
    def external_identities(self) -> ExternalIdentityRepositoryPort:
        return self._ext

    async def commit(self) -> None:
        await self._uow.commit()


class SqlAlchemyIdentityUnitOfWork(IdentityUnitOfWorkPort):
    """Opens a single ACID SQLAlchemy session transaction for identity use cases."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[IdentityUnitOfWorkScopePort]:
        async with self._db.session() as session:
            uow = BaseSqlAlchemyUnitOfWork(session)
            async with uow:
                yield _SqlAlchemyIdentityUowScope(uow)


__all__ = [
    "SessionExternalIdentityRepository",
    "SessionUserDirectoryRepository",
    "SqlAlchemyIdentityUnitOfWork",
]
