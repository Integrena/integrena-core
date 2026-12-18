"""SQLAlchemy repository adapter for ``control_cell_promotions``."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters._mappers import promotion_to_domain, save_promotion_in_session
from control_plane.adapters.models import ControlCellPromotionRecord
from control_plane.domain import DedicatedCellExportPlan
from control_plane.ports import CellPromotionRepositoryPort
from database import SessionProviderPort, run_db_read, run_db_write_result
from seedwork import DomainError, Result


class SqlAlchemyCellPromotionRepository(CellPromotionRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_cell_promotions``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def get_latest_for_tenant(self, tenant_id: str) -> DedicatedCellExportPlan | None:
        clean = tenant_id.strip()
        if not clean:
            return None

        async def _op(session: AsyncSession) -> DedicatedCellExportPlan | None:
            stmt = (
                select(ControlCellPromotionRecord)
                .where(ControlCellPromotionRecord.tenant_id == clean)
                .order_by(ControlCellPromotionRecord.created_at_utc.desc())
                .limit(1)
            )
            row = (await session.execute(stmt)).scalar_one_or_none()
            return promotion_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def save(
        self, plan: DedicatedCellExportPlan
    ) -> Result[DedicatedCellExportPlan, DomainError]:
        async def _op(session: AsyncSession) -> Result[DedicatedCellExportPlan, DomainError]:
            return await save_promotion_in_session(session, plan)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyCellPromotionRepository"]
