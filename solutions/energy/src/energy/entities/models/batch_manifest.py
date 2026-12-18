"""AMI BatchManifest domain model enforcing the Zero-Loss Reconciliation invariant."""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from datetime import datetime

from energy.entities.models.enums import BatchStatus
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import ConflictError, DomainError, Result, ValidationError, generate_id

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class BatchManifest:
    """Tracks one immutable Bronze file through Silver + Quarantine with zero-loss accounting."""

    id: str
    hes_vendor: str
    hes_endpoint_key: str
    bronze_uri: str
    bronze_sha256: str
    bronze_bytes: int
    raw_row_count: int
    valid_row_count: int
    quarantined_row_count: int
    duplicate_row_count: int
    status: BatchStatus
    received_at_utc: datetime
    correlation_id: str | None = None
    silver_uri: str | None = None
    quarantine_uri: str | None = None
    normalized_at_utc: datetime | None = None
    source_connection_id: str | None = None

    @classmethod
    def received(
        cls,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        bronze_uri: str,
        bronze_sha256: str,
        bronze_bytes: int,
        raw_row_count: int,
        received_at_utc: datetime,
        correlation_id: str | None = None,
        source_connection_id: str | None = None,
        batch_id: str | None = None,
    ) -> Result[BatchManifest, DomainError]:
        clean_vendor = hes_vendor.strip()
        clean_endpoint = hes_endpoint_key.strip()
        clean_bronze_uri = bronze_uri.strip()
        if not clean_vendor or not clean_endpoint or not clean_bronze_uri:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_METADATA",
                    message="hes_vendor, hes_endpoint_key, and bronze_uri must be non-empty.",
                    remediation_hint="Provide non-blank HES vendor, endpoint key, and Bronze URI.",
                )
            )
        clean_sha = bronze_sha256.strip().lower()
        if not _SHA256_RE.match(clean_sha):
            return Result.fail(
                ValidationError(
                    code="INVALID_BRONZE_SHA256",
                    message=f"bronze_sha256 must be a 64-character hex digest, got '{bronze_sha256}'.",
                    remediation_hint="Compute lowercase SHA-256 over the raw Bronze payload bytes before registering BatchManifest.",
                )
            )
        if bronze_bytes < 0 or raw_row_count < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_METRICS",
                    message="bronze_bytes and raw_row_count must be non-negative.",
                    remediation_hint="Verify Bronze file stat size and parser row counter.",
                )
            )
        if received_at_utc.tzinfo is None or received_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="received_at_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info when registering a BatchManifest.",
                )
            )
        return Result.ok(
            cls(
                id=batch_id or generate_id(EnergyIdPrefix.BATCH_MANIFEST),
                hes_vendor=clean_vendor,
                hes_endpoint_key=clean_endpoint,
                bronze_uri=clean_bronze_uri,
                bronze_sha256=clean_sha,
                bronze_bytes=bronze_bytes,
                raw_row_count=raw_row_count,
                valid_row_count=0,
                quarantined_row_count=0,
                duplicate_row_count=0,
                status=BatchStatus.RECEIVED,
                received_at_utc=received_at_utc,
                correlation_id=correlation_id,
                source_connection_id=(
                    source_connection_id.strip()
                    if source_connection_id and source_connection_id.strip()
                    else None
                ),
            )
        )

    @property
    def is_zero_loss_balanced(self) -> bool:
        return (
            self.raw_row_count >= 0
            and self.valid_row_count >= 0
            and self.quarantined_row_count >= 0
            and self.duplicate_row_count >= 0
            and self.raw_row_count
            == (self.valid_row_count + self.quarantined_row_count + self.duplicate_row_count)
        )

    def mark_processing(self) -> Result[BatchManifest, DomainError]:
        """Claim this manifest for active processing (allowed from RECEIVED or FAILED retry)."""
        if self.status not in (BatchStatus.RECEIVED, BatchStatus.FAILED):
            return Result.fail(
                ConflictError(
                    code="ILLEGAL_BATCH_TRANSITION",
                    message=f"Cannot transition batch '{self.id}' from {self.status.value} to PROCESSING.",
                    remediation_hint="Only RECEIVED or FAILED batches may be claimed for processing.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=BatchStatus.PROCESSING,
                valid_row_count=0,
                quarantined_row_count=0,
                duplicate_row_count=0,
            )
        )

    def with_raw_row_count(self, raw_row_count: int) -> Result[BatchManifest, DomainError]:
        """Record the exact parsed raw row count after streaming Bronze parsing completes."""
        if self.status not in (BatchStatus.RECEIVED, BatchStatus.PROCESSING):
            return Result.fail(
                ConflictError(
                    code="ILLEGAL_BATCH_TRANSITION",
                    message=(
                        f"Cannot mutate raw_row_count on batch '{self.id}' "
                        f"in status {self.status.value}."
                    ),
                    remediation_hint="Completed or failed manifests are immutable until re-claimed.",
                )
            )
        if raw_row_count < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_METRICS",
                    message=f"raw_row_count must be non-negative, got {raw_row_count}.",
                    remediation_hint="Verify streaming parser row counter.",
                )
            )
        return Result.ok(replace(self, raw_row_count=raw_row_count))

    def mark_failed(self) -> Result[BatchManifest, DomainError]:
        """Transition an in-flight batch to FAILED so retries can safely resume the same manifest ID."""
        if self.status in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED):
            return Result.fail(
                ConflictError(
                    code="ILLEGAL_BATCH_TRANSITION",
                    message=f"Cannot mark already completed batch '{self.id}' ({self.status.value}) as FAILED.",
                    remediation_hint="Completed batches are immutable; initiate a pipeline replay instead.",
                )
            )
        return Result.ok(replace(self, status=BatchStatus.FAILED))

    def mark_normalized(
        self,
        *,
        silver_uri: str | None,
        quarantine_uri: str | None,
        valid_row_count: int,
        quarantined_row_count: int,
        duplicate_row_count: int,
        normalized_at_utc: datetime,
    ) -> Result[BatchManifest, DomainError]:
        if self.status not in (BatchStatus.RECEIVED, BatchStatus.PROCESSING):
            return Result.fail(
                ConflictError(
                    code="ILLEGAL_BATCH_TRANSITION",
                    message=f"Cannot normalize batch '{self.id}' from status {self.status.value}.",
                    remediation_hint="Claim the batch as PROCESSING before finalizing normalization.",
                )
            )
        if valid_row_count < 0 or quarantined_row_count < 0 or duplicate_row_count < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_METRICS",
                    message=(
                        "valid_row_count, quarantined_row_count, and duplicate_row_count "
                        "must be non-negative."
                    ),
                    remediation_hint="Verify reconciliation counters before normalizing a batch.",
                )
            )
        if normalized_at_utc.tzinfo is None or normalized_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="normalized_at_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info when normalizing a BatchManifest.",
                )
            )
        clean_silver_uri = None if silver_uri is None else silver_uri.strip()
        if valid_row_count > 0 and not clean_silver_uri:
            return Result.fail(
                ValidationError(
                    code="INVALID_SILVER_URI",
                    message="silver_uri must be non-empty when valid_row_count > 0.",
                    remediation_hint="Persist Silver output before finalizing BatchManifest.",
                )
            )
        if silver_uri is not None and not clean_silver_uri:
            return Result.fail(
                ValidationError(
                    code="INVALID_SILVER_URI",
                    message="silver_uri must be None or a non-empty URI.",
                    remediation_hint="Pass None for silver_uri when valid_row_count is 0.",
                )
            )
        accounted = valid_row_count + quarantined_row_count + duplicate_row_count
        if accounted != self.raw_row_count:
            return Result.fail(
                ConflictError(
                    code="ZERO_LOSS_RECONCILIATION_MISMATCH",
                    message=(
                        f"Batch '{self.id}' accounted {accounted} rows "
                        f"({valid_row_count} valid + {quarantined_row_count} quarantined + "
                        f"{duplicate_row_count} duplicate) != {self.raw_row_count} raw rows."
                    ),
                    remediation_hint=(
                        "Inspect parser row counter and Quarantine split; never commit an "
                        "unbalanced AMI batch."
                    ),
                )
            )
        return Result.ok(
            replace(
                self,
                silver_uri=clean_silver_uri,
                quarantine_uri=quarantine_uri,
                valid_row_count=valid_row_count,
                quarantined_row_count=quarantined_row_count,
                duplicate_row_count=duplicate_row_count,
                status=BatchStatus.NORMALIZED,
                normalized_at_utc=normalized_at_utc,
            )
        )

    def mark_delivered(self) -> Result[BatchManifest, DomainError]:
        """Transition a NORMALIZED batch manifest to DELIVERED after downstream MDM ACK."""
        if self.status is not BatchStatus.NORMALIZED:
            return Result.fail(
                ConflictError(
                    code="ILLEGAL_BATCH_TRANSITION",
                    message=(
                        f"Cannot transition batch '{self.id}' from {self.status.value} to DELIVERED."
                    ),
                    remediation_hint="Only NORMALIZED batches may be marked DELIVERED.",
                )
            )
        return Result.ok(replace(self, status=BatchStatus.DELIVERED))
