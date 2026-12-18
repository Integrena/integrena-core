"""Explicit SQLAlchemy Data Mapper repository for zero-loss AMI BatchManifest persistence."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy.entities.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
)
from energy.entities.tables import BatchManifestRecord
from seedwork import ConflictError, DomainError, Result, ValidationError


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
        source_connection_id=record.source_connection_id,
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
        source_connection_id=manifest.source_connection_id,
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
            manifest.raw_row_count < 0
            or manifest.valid_row_count < 0
            or manifest.quarantined_row_count < 0
            or manifest.duplicate_row_count < 0
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_METRICS",
                    message=f"Refusing to persist negative row counts for batch '{manifest.id}'.",
                    remediation_hint="All batch reconciliation counts must be non-negative.",
                )
            )
        if (
            manifest.status in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED)
            and not manifest.is_zero_loss_balanced
        ):
            return Result.fail(
                ValidationError(
                    code="ZERO_LOSS_RECONCILIATION_MISMATCH",
                    message=f"Refusing to persist unbalanced normalized batch '{manifest.id}'.",
                    remediation_hint="Recompute valid + quarantined + duplicate counts before saving.",
                )
            )
        stmt = (
            select(BatchManifestRecord)
            .where(BatchManifestRecord.id == manifest.id)
            .with_for_update()
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        if existing is None:
            record = batch_manifest_to_record(manifest)
            try:
                async with self._session.begin_nested(), intercept_db_errors():
                    self._session.add(record)
                    await self._session.flush()
            except DuplicateEntityError:
                return Result.fail(
                    ConflictError(
                        code="DUPLICATE_BRONZE_FILE",
                        message=(
                            f"Bronze file with SHA-256 '{manifest.bronze_sha256}' "
                            "has already been ingested."
                        ),
                        remediation_hint="Inspect the existing BatchManifest by bronze_sha256 instead of re-ingesting.",
                    )
                )
            except ForeignKeyViolationError:
                return Result.fail(
                    ValidationError(
                        code="INVALID_SOURCE_CONNECTION_REFERENCE",
                        message=(
                            f"BatchManifest '{manifest.id}' references non-existent "
                            f"source_connection_id '{manifest.source_connection_id}'."
                        ),
                        remediation_hint="Ensure the referenced connection exists before persisting BatchManifest.",
                    )
                )
            return Result.ok(batch_manifest_to_domain(record))

        if existing.bronze_sha256 != manifest.bronze_sha256:
            return Result.fail(
                ConflictError(
                    code="BATCH_ID_CONFLICT",
                    message=(
                        f"Batch '{manifest.id}' already exists with a different bronze_sha256."
                    ),
                    remediation_hint="Generate a fresh batch_id for distinct Bronze payloads.",
                )
            )
        existing_status = BatchStatus(existing.status)
        allowed_transitions: dict[BatchStatus, frozenset[BatchStatus]] = {
            BatchStatus.RECEIVED: frozenset(
                {BatchStatus.PROCESSING, BatchStatus.NORMALIZED, BatchStatus.FAILED}
            ),
            BatchStatus.FAILED: frozenset({BatchStatus.PROCESSING}),
            BatchStatus.PROCESSING: frozenset(
                {BatchStatus.PROCESSING, BatchStatus.NORMALIZED, BatchStatus.FAILED}
            ),
            BatchStatus.NORMALIZED: frozenset({BatchStatus.DELIVERED}),
            BatchStatus.DELIVERED: frozenset(),
        }
        if manifest.status not in allowed_transitions[existing_status]:
            return Result.fail(
                ConflictError(
                    code="ILLEGAL_BATCH_TRANSITION",
                    message=(
                        f"Refusing status transition {existing_status.value} -> "
                        f"{manifest.status.value} for batch '{manifest.id}'."
                    ),
                    remediation_hint="Completed BatchManifests are immutable; create a replay batch instead.",
                )
            )

        if existing_status is BatchStatus.NORMALIZED and manifest.status is BatchStatus.DELIVERED:
            existing.status = manifest.status.value
        else:
            existing.raw_row_count = manifest.raw_row_count
            existing.silver_uri = manifest.silver_uri
            existing.quarantine_uri = manifest.quarantine_uri
            existing.valid_row_count = manifest.valid_row_count
            existing.quarantined_row_count = manifest.quarantined_row_count
            existing.duplicate_row_count = manifest.duplicate_row_count
            existing.status = manifest.status.value
            existing.normalized_at_utc = manifest.normalized_at_utc
        if manifest.source_connection_id is not None:
            existing.source_connection_id = manifest.source_connection_id
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                await self._session.flush()
        except ForeignKeyViolationError:
            return Result.fail(
                ValidationError(
                    code="INVALID_SOURCE_CONNECTION_REFERENCE",
                    message=(
                        f"BatchManifest '{manifest.id}' references non-existent "
                        f"source_connection_id '{manifest.source_connection_id}'."
                    ),
                    remediation_hint="Ensure the referenced connection exists before updating BatchManifest.",
                )
            )
        return Result.ok(batch_manifest_to_domain(existing))
