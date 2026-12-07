"""Explicit SQLAlchemy Data Mapper repository for zero-loss AMI BatchManifest persistence."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from integrena_canonical import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    DomainError,
    Result,
)
from integrena_runtime.db.exceptions import DuplicateEntityError
from integrena_runtime.db.interceptors import intercept_db_errors
from integrena_runtime.db.models import BatchManifestRecord


def batch_manifest_to_domain(record: BatchManifestRecord) -> BatchManifest:
    """Explicit dot-notation mapper from ORM BatchManifestRecord to pure BatchManifest."""
    return BatchManifest(
        id=record.id,
        hes_vendor=record.hes_vendor,
        hes_endpoint_key=record.hes_endpoint_key,
        correlation_id=record.correlation_id,
        bronze_uri=record.bronze_uri,
        bronze_sha256=record.bronze_sha256,
        bronze_bytes=record.bronze_bytes,
        silver_uri=record.silver_uri,
        quarantine_uri=record.quarantine_uri,
        raw_row_count=record.raw_row_count,
        valid_row_count=record.valid_row_count,
        quarantined_row_count=record.quarantined_row_count,
        duplicate_row_count=record.duplicate_row_count,
        status=BatchStatus(record.status),
        received_at_utc=record.received_at_utc,
        normalized_at_utc=record.normalized_at_utc,
    )


def batch_manifest_to_record(manifest: BatchManifest) -> BatchManifestRecord:
    """Explicit dot-notation mapper from pure BatchManifest to ORM BatchManifestRecord."""
    return BatchManifestRecord(
        id=manifest.id,
        hes_vendor=manifest.hes_vendor,
        hes_endpoint_key=manifest.hes_endpoint_key,
        correlation_id=manifest.correlation_id,
        bronze_uri=manifest.bronze_uri,
        bronze_sha256=manifest.bronze_sha256,
        bronze_bytes=manifest.bronze_bytes,
        silver_uri=manifest.silver_uri,
        quarantine_uri=manifest.quarantine_uri,
        raw_row_count=manifest.raw_row_count,
        valid_row_count=manifest.valid_row_count,
        quarantined_row_count=manifest.quarantined_row_count,
        duplicate_row_count=manifest.duplicate_row_count,
        status=manifest.status.value,
        received_at_utc=manifest.received_at_utc,
        normalized_at_utc=manifest.normalized_at_utc,
    )


class SqlAlchemyBatchManifestRepository(BatchManifestRepositoryPort):
    """PostgreSQL repository enforcing idempotent SHA-256 ingestion and zero-loss updates."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        record = await self._session.get(BatchManifestRecord, batch_id)
        return None if record is None else batch_manifest_to_domain(record)

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        stmt = select(BatchManifestRecord).where(
            BatchManifestRecord.bronze_sha256 == bronze_sha256.strip().lower()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else batch_manifest_to_domain(record)

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        if (
            manifest.status in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED)
            and not manifest.is_zero_loss_balanced
        ):
            return Result.fail(
                DomainError(
                    code="ZERO_LOSS_RECONCILIATION_MISMATCH",
                    message=f"Refusing to persist unbalanced normalized batch '{manifest.id}'.",
                    remediation_hint="Recompute valid + quarantined + duplicate counts before saving.",
                )
            )
        existing = await self._session.get(BatchManifestRecord, manifest.id)
        if existing is None:
            record = batch_manifest_to_record(manifest)
            try:
                async with self._session.begin_nested(), intercept_db_errors():
                    self._session.add(record)
                    await self._session.flush()
            except DuplicateEntityError:
                return Result.fail(
                    DomainError(
                        code="DUPLICATE_BRONZE_FILE",
                        message=(
                            f"Bronze file with SHA-256 '{manifest.bronze_sha256}' "
                            "has already been ingested."
                        ),
                        remediation_hint="Inspect the existing BatchManifest by bronze_sha256 instead of re-ingesting.",
                    )
                )
            return Result.ok(batch_manifest_to_domain(record))

        existing.silver_uri = manifest.silver_uri
        existing.quarantine_uri = manifest.quarantine_uri
        existing.valid_row_count = manifest.valid_row_count
        existing.quarantined_row_count = manifest.quarantined_row_count
        existing.duplicate_row_count = manifest.duplicate_row_count
        existing.status = manifest.status.value
        existing.normalized_at_utc = manifest.normalized_at_utc
        await self._session.flush()
        return Result.ok(batch_manifest_to_domain(existing))
