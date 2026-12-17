"""Co-located CQRS read use case for Canonical IEC 61968-9 Meter Events."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from energy_api_plugin.ports import EnergyOpsStorePort
from energy_canonical import (
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from http_api import OpsPage
from seedwork import DomainError, Result, ValidationError, require_aware_utc


@dataclass(frozen=True)
class ListMeterEventsQuery:
    """Co-located CQRS query DTO for paginated canonical Meter Events listing."""

    query: str | None = None
    event_category: MeterEventCategory | None = None
    severity: MeterEventSeverity | None = None
    status: MeterEventStatus | None = None
    hes_vendor: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
    meter_serial: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    limit: int = 100
    offset: int = 0


class ListMeterEventsUseCase:
    """Lists paginated canonical Meter Events through EnergyOpsStorePort."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(
        self, query: ListMeterEventsQuery
    ) -> Result[OpsPage[MeterEvent], DomainError]:
        if query.from_utc is not None:
            from_err = require_aware_utc(query.from_utc, field_name="from_utc")
            if from_err is not None:
                return Result.fail(from_err)
        if query.to_utc is not None:
            to_err = require_aware_utc(query.to_utc, field_name="to_utc")
            if to_err is not None:
                return Result.fail(to_err)
        if (
            query.from_utc is not None
            and query.to_utc is not None
            and query.from_utc > query.to_utc
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIME_RANGE",
                    message="from_utc must be less than or equal to to_utc.",
                    remediation_hint="Provide a valid UTC date range where from_utc <= to_utc.",
                )
            )
        page = await self._ops_store.list_meter_events(
            query=query.query,
            event_category=query.event_category,
            severity=query.severity,
            status=query.status,
            hes_vendor=query.hes_vendor,
            feeder_id=query.feeder_id,
            transformer_id=query.transformer_id,
            meter_serial=query.meter_serial,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(page)
