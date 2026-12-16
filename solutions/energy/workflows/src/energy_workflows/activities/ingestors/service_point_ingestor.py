"""ServicePoint (Physical Delivery Point) entity record ingestor writing into service_points."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import (
    CanonicalSyncEntityType,
    CommodityType,
    ServicePoint,
    ServicePointLifecycleStatus,
    ServicePointRepositoryPort,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    first_non_empty_str,
    first_present_value,
    parse_strenum_result,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class ServicePointRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming CIS service point payloads and upserts service_points."""

    def __init__(self, service_point_repo: ServicePointRepositoryPort) -> None:
        self._service_points = service_point_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.SERVICE_POINT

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
                    message="ServicePoint sync record is missing 'service_point_code'.",
                    remediation_hint="Include service_point_code in synced service point payloads.",
                )
            )
        commodity_res = parse_strenum_result(
            record.get("commodity_type"),
            CommodityType,
            CommodityType.ELECTRIC,
            field_name="commodity_type",
        )
        if commodity_res.is_err:
            return Result.fail(commodity_res.unwrap_err())
        raw_status = first_present_value(record, "lifecycle_status", "status")
        status_res = parse_strenum_result(
            raw_status,
            ServicePointLifecycleStatus,
            ServicePointLifecycleStatus.ENERGIZED,
            field_name="lifecycle_status",
            aliases={"ACTIVE": ServicePointLifecycleStatus.ENERGIZED},
        )
        if status_res.is_err:
            return Result.fail(status_res.unwrap_err())
        sp_res = ServicePoint.create(
            service_point_code=sp_code,
            premise_code=first_non_empty_str(record, "premise_code", "premise_id"),
            account_number=str_or_none(record.get("account_number")),
            commodity_type=commodity_res.unwrap(),
            voltage_level=str_or_none(record.get("voltage_level")),
            service_class=str_or_none(record.get("service_class")),
            lifecycle_status=status_res.unwrap(),
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            updated_at_utc=now_utc,
        )
        if sp_res.is_err:
            return Result.fail(sp_res.unwrap_err())
        save_res = await self._service_points.upsert(sp_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(None)


__all__ = ["ServicePointRecordIngestor"]
