"""MeterAsset entity record ingestor writing SCD Type-2 rows into meter_assets."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from canonical import (
    CanonicalSyncEntityType,
    MeterAsset,
    MeterAssetRepositoryPort,
)
from energy.activities.ingestors.base import (
    EntityRecordIngestorPort,
    parse_decimal,
    str_or_default,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class MeterAssetRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming HES/CIS meter asset payloads and upserts SCD2 meter_assets."""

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
        hes_vendor = str_or_default(record.get("hes_vendor"), "landis_gyr").lower()
        hes_endpoint_key = str_or_default(record.get("hes_endpoint_key"), f"{hes_vendor}-default")
        hes_device_id = str_or_default(record.get("hes_device_id"), serial)
        tz_name = str_or_default(
            record.get("meter_timezone") or record.get("iana_timezone"),
            "America/Chicago",
        )
        multiplier = parse_decimal(
            record.get("ct_pt_multiplier") or record.get("multiplier"),
            Decimal("1"),
        )
        asset_res = MeterAsset.create(
            meter_serial=serial,
            hes_vendor=hes_vendor,
            hes_endpoint_key=hes_endpoint_key,
            hes_device_id=hes_device_id,
            iana_timezone=tz_name,
            effective_from_utc=now_utc,
            service_point_id=str_or_none(record.get("service_point_id")),
            premise_id=str_or_none(record.get("premise_id")),
            sap_equipment_id=str_or_none(record.get("sap_equipment_id")),
            transformer_id=str_or_none(record.get("transformer_id")),
            feeder_id=str_or_none(record.get("feeder_id")),
            multiplier=multiplier,
        )
        if asset_res.is_err:
            return Result.fail(asset_res.unwrap_err())
        save_res = await self._meter_assets.upsert_scd2(asset_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(None)


__all__ = ["MeterAssetRecordIngestor"]
