"""Consumer (Customer / Billing Account) entity record ingestor writing into consumers."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import (
    CanonicalSyncEntityType,
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRepositoryPort,
    ConsumerType,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    first_non_empty_str,
    first_present_value,
    parse_optional_datetime_result,
    parse_strenum_result,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class ConsumerRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming CIS customer payloads and upserts consumers."""

    def __init__(self, consumer_repo: ConsumerRepositoryPort) -> None:
        self._consumers = consumer_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.CONSUMER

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
        account_number = str_or_none(record.get("account_number"))
        full_name = first_non_empty_str(record, "full_name", "customer_name")
        if account_number is None or full_name is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_CONSUMER_KEYS",
                    message="Consumer record requires non-empty account_number and full_name.",
                    remediation_hint="Include account_number and full_name fields in CIS Consumer sync payloads.",
                )
            )
        effective_res = parse_optional_datetime_result(
            record.get("effective_from_utc"),
            field_name="effective_from_utc",
        )
        if effective_res.is_err:
            return Result.fail(effective_res.unwrap_err())
        ctype_res = parse_strenum_result(
            record.get("consumer_type"),
            ConsumerType,
            ConsumerType.RESIDENTIAL,
            field_name="consumer_type",
        )
        if ctype_res.is_err:
            return Result.fail(ctype_res.unwrap_err())
        raw_status = first_present_value(record, "lifecycle_status", "status")
        status_res = parse_strenum_result(
            raw_status,
            ConsumerLifecycleStatus,
            ConsumerLifecycleStatus.ACTIVE,
            field_name="lifecycle_status",
        )
        if status_res.is_err:
            return Result.fail(status_res.unwrap_err())
        consumer_res = Consumer.create(
            account_number=account_number,
            full_name=full_name,
            consumer_type=ctype_res.unwrap(),
            email=str_or_none(record.get("email")),
            phone=str_or_none(record.get("phone")),
            billing_cycle=str_or_none(record.get("billing_cycle")),
            lifecycle_status=status_res.unwrap(),
            effective_from_utc=effective_res.unwrap(),
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            updated_at_utc=now_utc,
        )
        if consumer_res.is_err:
            return Result.fail(consumer_res.unwrap_err())
        save_res = await self._consumers.upsert(consumer_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(None)


__all__ = ["ConsumerRecordIngestor"]
