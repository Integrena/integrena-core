"""GridTopology read-only listing, counting, and lookup queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import ColumnElement, desc, func, or_, select

from energy.entities.models import GridTopology
from energy.entities.repositories.grid_topology_repository import grid_topology_to_domain
from energy.entities.repositories.ops_read._common import (
    SERIAL_CHUNK_SIZE,
    _OpsReadBase,
    escape_ilike,
    validate_pagination,
)
from energy.entities.tables import GridTopologyRecord


def _build_grid_topology_predicates(
    *,
    query: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(GridTopologyRecord.source_connection_id == source_connection_id.strip())
    if query and query.strip():
        pattern = escape_ilike(query.strip())
        predicates.append(
            or_(
                GridTopologyRecord.id.ilike(pattern, escape="\\"),
                GridTopologyRecord.service_point_code.ilike(pattern, escape="\\"),
                GridTopologyRecord.substation_id.ilike(pattern, escape="\\"),
                GridTopologyRecord.feeder_id.ilike(pattern, escape="\\"),
                GridTopologyRecord.transformer_id.ilike(pattern, escape="\\"),
            )
        )
    return predicates


class _OpsGridTopologyMixin(_OpsReadBase):
    """Read-only queries for GridTopology records."""

    async def list_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[GridTopology, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        predicates = _build_grid_topology_predicates(
            query=query, source_connection_id=source_connection_id
        )
        stmt = (
            select(GridTopologyRecord)
            .where(*predicates)
            .order_by(
                desc(GridTopologyRecord.updated_at_utc),
                GridTopologyRecord.service_point_code.asc(),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(grid_topology_to_domain(r) for r in rows)

    async def count_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_grid_topology_predicates(
            query=query, source_connection_id=source_connection_id
        )
        stmt = select(func.count(GridTopologyRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_grid_topology_by_id_or_sp_code(self, identifier: str) -> GridTopology | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(GridTopologyRecord)
            .where(
                or_(
                    GridTopologyRecord.id == clean,
                    GridTopologyRecord.service_point_code == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else grid_topology_to_domain(row)

    async def get_grid_topology_by_sp_codes(
        self, sp_codes: Sequence[str]
    ) -> Mapping[str, GridTopology]:
        clean = sorted({s.strip() for s in sp_codes if s.strip()})
        found: dict[str, GridTopology] = {}
        for idx in range(0, len(clean), SERIAL_CHUNK_SIZE):
            chunk = clean[idx : idx + SERIAL_CHUNK_SIZE]
            stmt = select(GridTopologyRecord).where(
                GridTopologyRecord.service_point_code.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.service_point_code] = grid_topology_to_domain(row)
        return found
