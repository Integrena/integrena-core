"""Premise (Physical Location) entity record ingestor writing into premises."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import (
    CanonicalSyncEntityType,
    Premise,
    PremiseRepositoryPort,
    PremiseType,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    first_non_empty_str,
    parse_optional_decimal,
    parse_optional_strenum_result,
    str_or_default,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class PremiseRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming CIS/GIS premise payloads and upserts premises."""

    def __init__(self, premise_repo: PremiseRepositoryPort) -> None:
        self._premises = premise_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.PREMISE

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
        premise_code = first_non_empty_str(record, "premise_code", "premise_id")
        if premise_code is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_PREMISE_CODE",
                    message="Premise sync record is missing 'premise_code'.",
                    remediation_hint="Include premise_code in synced premise payloads.",
                )
            )
        lat_res = parse_optional_decimal(record.get("latitude"), field_name="latitude")
        if lat_res.is_err:
            return Result.fail(lat_res.unwrap_err())
        lon_res = parse_optional_decimal(record.get("longitude"), field_name="longitude")
        if lon_res.is_err:
            return Result.fail(lon_res.unwrap_err())
        ptype_res = parse_optional_strenum_result(
            record.get("premise_type"),
            PremiseType,
            field_name="premise_type",
        )
        if ptype_res.is_err:
            return Result.fail(ptype_res.unwrap_err())
        premise_res = Premise.create(
            premise_code=premise_code,
            street_address=str_or_none(record.get("street_address")),
            city=str_or_none(record.get("city")),
            state_region=first_non_empty_str(record, "state_region", "state"),
            postal_code=str_or_none(record.get("postal_code")),
            country_code=str_or_default(record.get("country_code"), "US"),
            premise_type=ptype_res.unwrap(),
            latitude=lat_res.unwrap(),
            longitude=lon_res.unwrap(),
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            updated_at_utc=now_utc,
        )
        if premise_res.is_err:
            return Result.fail(premise_res.unwrap_err())
        save_res = await self._premises.upsert(premise_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(None)


__all__ = ["PremiseRecordIngestor"]
