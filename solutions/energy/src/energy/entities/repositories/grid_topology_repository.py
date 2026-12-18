"""Explicit SQLAlchemy Data Mapper repository for GIS GridTopology entities."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    GridTopology,
    GridTopologyRepositoryPort,
    PhaseConfiguration,
)
from energy.entities.repositories._master_upsert import upsert_by_business_key
from energy.entities.tables import GridTopologyRecord
from seedwork import DomainError, Result


def grid_topology_to_domain(record: GridTopologyRecord) -> GridTopology:
    """Explicit dot-notation mapper from ORM GridTopologyRecord to pure GridTopology."""
    return GridTopology(
        id=record.id,
        service_point_code=record.service_point_code,
        substation_id=record.substation_id,
        feeder_id=record.feeder_id,
        transformer_id=record.transformer_id,
        phase_configuration=(
            PhaseConfiguration(record.phase_configuration) if record.phase_configuration else None
        ),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_topology(record: GridTopologyRecord, topology: GridTopology) -> None:
    record.substation_id = topology.substation_id
    record.feeder_id = topology.feeder_id
    record.transformer_id = topology.transformer_id
    record.phase_configuration = (
        topology.phase_configuration.value if topology.phase_configuration else None
    )
    if topology.source_connection_id is not None:
        record.source_connection_id = topology.source_connection_id
    if topology.source_event_id is not None:
        record.source_event_id = topology.source_event_id
    if topology.updated_at_utc is not None:
        record.updated_at_utc = topology.updated_at_utc


class SqlAlchemyGridTopologyRepository(GridTopologyRepositoryPort):
    """Session-bound SQLAlchemy repository for GIS GridTopology records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        stmt = select(GridTopologyRecord).where(
            GridTopologyRecord.service_point_code == service_point_code.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else grid_topology_to_domain(record)

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        lock_stmt = (
            select(GridTopologyRecord)
            .where(GridTopologyRecord.service_point_code == topology.service_point_code)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="GridTopology",
            business_key=topology.service_point_code,
            new_record=lambda: GridTopologyRecord(
                id=topology.id, service_point_code=topology.service_point_code
            ),
            apply_fields=lambda rec: _apply_topology(rec, topology),
            to_domain=grid_topology_to_domain,
        )
