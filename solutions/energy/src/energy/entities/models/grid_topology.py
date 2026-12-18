"""Pure GridTopology domain model separating GIS electrical network from pure MeterAsset data."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from energy.entities.models.enums import PhaseConfiguration
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import DomainError, Result, ValidationError, generate_id
from seedwork.validation import normalize_optional_utc


def _clean(value: str | None) -> str | None:
    return value.strip() if value and value.strip() else None


@dataclass(frozen=True)
class GridTopology:
    """GIS electrical connectivity (Substation -> Feeder -> Transformer) keyed by ServicePoint code."""

    id: str
    service_point_code: str
    substation_id: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
    phase_configuration: PhaseConfiguration | None = None
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        service_point_code: str,
        substation_id: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        phase_configuration: PhaseConfiguration | None = None,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        topology_id: str | None = None,
    ) -> Result[GridTopology, DomainError]:
        clean_sp = service_point_code.strip()
        if not clean_sp:
            return Result.fail(
                ValidationError(
                    code="INVALID_GRID_TOPOLOGY",
                    message="service_point_code must be non-empty.",
                    remediation_hint="Provide the ServicePoint business code when persisting GIS GridTopology.",
                )
            )
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        return Result.ok(
            cls(
                id=_clean(topology_id) or generate_id(EnergyIdPrefix.GRID_TOPOLOGY),
                service_point_code=clean_sp,
                substation_id=_clean(substation_id),
                feeder_id=_clean(feeder_id),
                transformer_id=_clean(transformer_id),
                phase_configuration=phase_configuration,
                source_connection_id=_clean(source_connection_id),
                source_event_id=_clean(source_event_id),
                updated_at_utc=upd_res.unwrap(),
            )
        )
