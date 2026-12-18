"""SQLAlchemy repository adapter for ``control_apps``."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters._mappers import app_to_domain
from control_plane.adapters.models import ControlAppRecord
from control_plane.domain import SaasAppSpec
from control_plane.ports import AppCatalogRepositoryPort
from database import (
    DuplicateEntityError,
    SessionProviderPort,
    intercept_db_errors,
    run_db_read,
    run_db_write_result,
)
from seedwork import ConflictError, DomainError, Result


class SqlAlchemyAppCatalogRepository(AppCatalogRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_apps``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def get_by_slug(self, app_slug: str) -> SaasAppSpec | None:
        clean = app_slug.strip().lower()
        if not clean:
            return None

        async def _op(session: AsyncSession) -> SaasAppSpec | None:
            row = await session.get(ControlAppRecord, clean)
            return app_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def save(self, app: SaasAppSpec) -> Result[SaasAppSpec, DomainError]:
        async def _op(session: AsyncSession) -> Result[SaasAppSpec, DomainError]:
            try:
                async with intercept_db_errors():
                    existing = await session.get(ControlAppRecord, app.app_slug)
                    if existing is None:
                        session.add(
                            ControlAppRecord(
                                app_slug=app.app_slug,
                                display_name=app.display_name,
                                is_active=app.is_active,
                                dedicated_only=app.dedicated_only,
                            )
                        )
                    else:
                        existing.display_name = app.display_name
                        existing.is_active = app.is_active
                        existing.dedicated_only = app.dedicated_only
                    await session.flush()
            except DuplicateEntityError as exc:
                return Result.fail(ConflictError(code="APP_CONFLICT", message=str(exc)))
            return Result.ok(app)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyAppCatalogRepository"]
