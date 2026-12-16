"""IntervalReading ingestor enforcing Zero-Loss routing through the Bronze/Pre-VEE AMI pipeline."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import CanonicalSyncEntityType
from energy_workflows.activities.ingestors.base import EntityRecordIngestorPort
from seedwork import DomainError, JsonDict, Result, ValidationError


class IntervalReadingRecordIngestor(EntityRecordIngestorPort):
    """Rejects row-wise entity sync for AMI intervals so Zero-Loss accounting never drops readings."""

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.INTERVAL_READINGS

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[None, DomainError]:
        _ = (record, correlation_id, now_utc, source_connection_id, source_event_id)
        return Result.fail(
            ValidationError(
                code="INTERVAL_STREAM_USE_BRONZE_PIPELINE",
                message=(
                    "Interval readings must be ingested through the batch interval "
                    "pipeline, not row-wise connection entity sync."
                ),
                remediation_hint=(
                    "Configure an interval extraction or batch drop flow for interval readings "
                    "instead of row-wise entity sync."
                ),
            )
        )


__all__ = ["IntervalReadingRecordIngestor"]
