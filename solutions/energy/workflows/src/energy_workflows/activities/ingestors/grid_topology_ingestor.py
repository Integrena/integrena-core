"""GridTopology entity record ingestor writing GIS connectivity into grid_topology."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import (
    CanonicalSyncEntityType,
    GridTopology,
    GridTopologyRepositoryPort,
    PhaseConfiguration,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    first_non_empty_str,
    parse_optional_strenum_result,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class GridTopologyRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming GIS network topology payloads and upserts grid_topology."""

    def __init__(self, grid_topology_repo: GridTopologyRepositoryPort) -> None:
        self._grid_topology = grid_topology_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.GRID_TOPOLOGY

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[None, DomainError]:
        _ = correlation_id
        sp_code = first_non_empty_str(record, "service_point_code", "service_point_id")
        if sp_code is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_SERVICE_POINT_CODE",
                    message="GridTopology sync record is missing 'service_point_code'.",
                    remediation_hint="Include service_point_code in GIS GridTopology payloads.",
                )
            )
        phase_res = parse_optional_strenum_result(
            record.get("phase_configuration"),
            PhaseConfiguration,
            field_name="phase_configuration",
        )
        if phase_res.is_err:
            return Result.fail(phase_res.unwrap_err())
        topo_res = GridTopology.create(
            service_point_code=sp_code,
            substation_id=str_or_none(record.get("substation_id")),
            feeder_id=str_or_none(record.get("feeder_id")),
            transformer_id=str_or_none(record.get("transformer_id")),
            phase_configuration=phase_res.unwrap(),
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            updated_at_utc=now_utc,
        )
        if topo_res.is_err:
            return Result.fail(topo_res.unwrap_err())
        save_res = await self._grid_topology.upsert(topo_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(None)


__all__ = ["GridTopologyRecordIngestor"]
