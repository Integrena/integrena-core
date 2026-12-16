"""MeterAsset entity record ingestor writing SCD Type-2 rows into meter_assets."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from energy_canonical import (
    CanonicalSyncEntityType,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterLifecycleStatus,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    first_non_empty_str,
    first_present_value,
    parse_bool_result,
    parse_int_result,
    parse_optional_decimal,
    parse_strenum_result,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class MeterAssetRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming CIS/ERP meter asset payloads and upserts SCD2 meter_assets."""

    def __init__(self, meter_asset_repo: MeterAssetRepositoryPort) -> None:
        self._meter_assets = meter_asset_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.METER_ASSET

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
        serial = str_or_none(record.get("meter_serial"))
        if serial is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_METER_SERIAL",
                    message="MeterAsset sync record is missing 'meter_serial'.",
                    remediation_hint="Include meter_serial in synced meter asset payloads.",
                )
            )
        tz_name = (
            first_non_empty_str(record, "meter_timezone", "iana_timezone") or "America/Chicago"
        )
        raw_multiplier = first_present_value(record, "ct_pt_multiplier", "multiplier")
        multiplier_res = parse_optional_decimal(raw_multiplier, field_name="multiplier")
        if multiplier_res.is_err:
            return Result.fail(multiplier_res.unwrap_err())
        parsed_multiplier = multiplier_res.unwrap()
        multiplier = parsed_multiplier if parsed_multiplier is not None else Decimal("1")
        if multiplier <= Decimal("0"):
            return Result.fail(
                ValidationError(
                    code="INVALID_METER_MULTIPLIER",
                    message="Meter multiplier must be greater than zero.",
                    remediation_hint="Provide a positive numeric ct_pt_multiplier/multiplier.",
                )
            )
        raw_status = first_present_value(record, "lifecycle_status", "status")
        status_res = parse_strenum_result(
            raw_status,
            MeterLifecycleStatus,
            MeterLifecycleStatus.ENERGIZED,
            field_name="lifecycle_status",
            aliases={"ACTIVE": MeterLifecycleStatus.ENERGIZED},
        )
        if status_res.is_err:
            return Result.fail(status_res.unwrap_err())
        digits_res = parse_int_result(
            record.get("register_digits"),
            5,
            field_name="register_digits",
        )
        if digits_res.is_err:
            return Result.fail(digits_res.unwrap_err())
        solar_res = parse_bool_result(
            record.get("is_solar_bidirectional"),
            False,
            field_name="is_solar_bidirectional",
        )
        if solar_res.is_err:
            return Result.fail(solar_res.unwrap_err())
        asset_res = MeterAsset.create(
            meter_serial=serial,
            iana_timezone=tz_name,
            effective_from_utc=now_utc,
            service_point_code=first_non_empty_str(
                record, "service_point_code", "service_point_id"
            ),
            manufacturer=str_or_none(record.get("manufacturer")),
            model_code=str_or_none(record.get("model_code")),
            multiplier=multiplier,
            register_digits=digits_res.unwrap(),
            is_solar_bidirectional=solar_res.unwrap(),
            lifecycle_status=status_res.unwrap(),
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
        )
        if asset_res.is_err:
            return Result.fail(asset_res.unwrap_err())
        save_res = await self._meter_assets.upsert_scd2(asset_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(None)


__all__ = ["MeterAssetRecordIngestor"]
