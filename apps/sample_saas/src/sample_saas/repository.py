"""Tenancy-free SQLAlchemy Data Mapper repository for ``sample_saas`` workspace items."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    DuplicateEntityError,
    SessionProviderPort,
    intercept_db_errors,
    run_db_read,
    run_db_write_result,
)
from sample_saas.domain import WorkspaceItem
from sample_saas.models import SampleWorkspaceItemRecord
from seedwork import ConflictError, DomainError, Result


@runtime_checkable
class SampleWorkspaceRepositoryPort(Protocol):
    """Port for workspace item persistence, decoupled from HTTP routes."""

    async def create_item(self, item: WorkspaceItem) -> Result[WorkspaceItem, DomainError]: ...

    async def get_by_slug(self, slug: str) -> WorkspaceItem | None: ...

    async def list_items(self) -> tuple[WorkspaceItem, ...]: ...


def _to_domain(row: SampleWorkspaceItemRecord) -> WorkspaceItem:
    return WorkspaceItem(
        id=row.id,
        slug=row.slug,
        title=row.title,
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


class SqlAlchemySampleWorkspaceRepository(SampleWorkspaceRepositoryPort):
    """Executes standard tenancy-free queries; Data Plane PG16 RLS isolates tenants automatically."""

    def __init__(self, *, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def create_item(self, item: WorkspaceItem) -> Result[WorkspaceItem, DomainError]:
        async def _op(session: AsyncSession) -> Result[WorkspaceItem, DomainError]:
            try:
                async with intercept_db_errors():
                    session.add(
                        SampleWorkspaceItemRecord(
                            id=item.id,
                            slug=item.slug,
                            title=item.title,
                            created_at_utc=item.created_at_utc,
                            updated_at_utc=item.updated_at_utc,
                        )
                    )
                    await session.flush()
            except DuplicateEntityError as exc:
                return Result.fail(ConflictError(code="ITEM_SLUG_CONFLICT", message=str(exc)))
            return Result.ok(item)

        return await run_db_write_result(self._db, _op)

    async def get_by_slug(self, slug: str) -> WorkspaceItem | None:
        clean = slug.strip().lower()
        if not clean:
            return None

        async def _op(session: AsyncSession) -> WorkspaceItem | None:
            stmt = select(SampleWorkspaceItemRecord).where(SampleWorkspaceItemRecord.slug == clean)
            row = (await session.execute(stmt)).scalar_one_or_none()
            return _to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def list_items(self) -> tuple[WorkspaceItem, ...]:
        async def _op(session: AsyncSession) -> tuple[WorkspaceItem, ...]:
            stmt = select(SampleWorkspaceItemRecord).order_by(
                SampleWorkspaceItemRecord.created_at_utc.asc()
            )
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(_to_domain(r) for r in rows)

        return await run_db_read(self._db, _op)


__all__ = ["SampleWorkspaceRepositoryPort", "SqlAlchemySampleWorkspaceRepository"]
