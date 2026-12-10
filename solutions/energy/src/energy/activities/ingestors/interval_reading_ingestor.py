"""IntervalReading ingestor enforcing Zero-Loss routing through the Bronze/Pre-VEE AMI pipeline."""

from __future__ import annotations

from datetime import datetime

from canonical import CanonicalSyncEntityType
from energy.activities.ingestors.base import EntityRecordIngestorPort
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
    ) -> Result[None, DomainError]:
        _ = (record, correlation_id, now_utc)
        return Result.fail(
            ValidationError(
                code="INTERVAL_STREAM_USE_BRONZE_PIPELINE",
                message=(
                    "AMI interval readings must be ingested through the Bronze/Pre-VEE AMI "
                    "pipeline, not row-wise connection entity sync."
                ),
                remediation_hint=(
                    "Configure an HES AMI extraction or Bronze drop flow for interval readings "
                    "instead of row-wise entity sync."
                ),
            )
        )


__all__ = ["IntervalReadingRecordIngestor"]
