"""AMI BatchManifest domain model enforcing the Zero-Loss Reconciliation invariant."""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from datetime import datetime

from integrena_canonical.enums import BatchStatus
from integrena_canonical.ids import IdPrefix, generate_id
from integrena_canonical.result import DomainError, Result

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
        batch_id: str | None = None,
    ) -> Result[BatchManifest, DomainError]:
        clean_sha = bronze_sha256.strip().lower()
        if not _SHA256_RE.match(clean_sha):
            return Result.fail(
                DomainError(
                    code="INVALID_BRONZE_SHA256",
                    message=f"bronze_sha256 must be a 64-character hex digest, got '{bronze_sha256}'.",
                    remediation_hint="Compute lowercase SHA-256 over the raw Bronze payload bytes before registering BatchManifest.",
                )
            )
        if bronze_bytes < 0 or raw_row_count < 0:
            return Result.fail(
                DomainError(
                    code="INVALID_BATCH_METRICS",
                    message="bronze_bytes and raw_row_count must be non-negative.",
                    remediation_hint="Verify Bronze file stat size and parser row counter.",
                )
            )
        if received_at_utc.tzinfo is None or received_at_utc.utcoffset() is None:
            return Result.fail(
                DomainError(
                    code="NAIVE_TIMESTAMP",
                    message="received_at_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info when registering a BatchManifest.",
                )
            )
        return Result.ok(
            cls(
                id=batch_id or generate_id(IdPrefix.BATCH_MANIFEST),
                hes_vendor=hes_vendor.strip(),
                hes_endpoint_key=hes_endpoint_key.strip(),
                bronze_uri=bronze_uri.strip(),
                bronze_sha256=clean_sha,
                bronze_bytes=bronze_bytes,
                raw_row_count=raw_row_count,
                valid_row_count=0,
                quarantined_row_count=0,
                duplicate_row_count=0,
                status=BatchStatus.RECEIVED,
                received_at_utc=received_at_utc,
                correlation_id=correlation_id,
            )
        )

    @property
    def is_zero_loss_balanced(self) -> bool:
        return self.raw_row_count == (
            self.valid_row_count + self.quarantined_row_count + self.duplicate_row_count
        )

    def mark_normalized(
        self,
        *,
        silver_uri: str,
        quarantine_uri: str | None,
        valid_row_count: int,
        quarantined_row_count: int,
        duplicate_row_count: int,
        normalized_at_utc: datetime,
    ) -> Result[BatchManifest, DomainError]:
        accounted = valid_row_count + quarantined_row_count + duplicate_row_count
        if accounted != self.raw_row_count:
            return Result.fail(
                DomainError(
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
                silver_uri=silver_uri,
                quarantine_uri=quarantine_uri,
                valid_row_count=valid_row_count,
                quarantined_row_count=quarantined_row_count,
                duplicate_row_count=duplicate_row_count,
                status=BatchStatus.NORMALIZED,
                normalized_at_utc=normalized_at_utc,
            )
        )
