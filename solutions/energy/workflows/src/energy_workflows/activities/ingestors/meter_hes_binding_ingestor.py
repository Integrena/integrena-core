"""MeterHesBinding entity record ingestor writing HES routing into meter_hes_bindings."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import (
    CanonicalSyncEntityType,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    str_or_default,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class MeterHesBindingRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming HES registration payloads and upserts meter_hes_bindings."""

    def __init__(self, hes_binding_repo: MeterHesBindingRepositoryPort) -> None:
        self._hes_bindings = hes_binding_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.METER_HES_BINDING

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
        hes_vendor = str_or_none(record.get("hes_vendor"))
        hes_endpoint_key = str_or_none(record.get("hes_endpoint_key"))
        if serial is None or hes_vendor is None or hes_endpoint_key is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_HES_BINDING_KEYS",
                    message="MeterHesBinding record requires meter_serial, hes_vendor, and hes_endpoint_key.",
                    remediation_hint="Include meter_serial, hes_vendor, and hes_endpoint_key in HES sync payloads.",
                )
            )
        hes_device_id = str_or_default(record.get("hes_device_id"), serial)
        protocol = str_or_default(record.get("protocol"), "REST").upper()
        binding_res = MeterHesBinding.create(
            meter_serial=serial,
            hes_vendor=hes_vendor,
            hes_endpoint_key=hes_endpoint_key,
            hes_device_id=hes_device_id,
            protocol=protocol,
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            updated_at_utc=now_utc,
        )
        if binding_res.is_err:
            return Result.fail(binding_res.unwrap_err())
        save_res = await self._hes_bindings.upsert(binding_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(None)


__all__ = ["MeterHesBindingRecordIngestor"]
