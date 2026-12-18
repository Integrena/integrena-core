"""Batch manifest, Silver batch, and extraction job/slice read queries."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import ColumnElement, desc, exists, func, select

from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
)
from energy.entities.repositories.batch_manifest_repository import batch_manifest_to_domain
from energy.entities.repositories.extraction_job_repository import (
    extraction_job_to_domain,
    extraction_slice_to_domain,
)
from energy.entities.repositories.ops_read._common import (
    SERIAL_CHUNK_SIZE,
    _OpsReadBase,
    require_aware_utc,
    validate_pagination,
)
from energy.entities.tables import (
    BatchManifestRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
)


def _build_silver_batch_predicates(
    *,
    hes_vendor: str | None,
    batch_id: str | None,
    source_connection_id: str | None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = [BatchManifestRecord.silver_uri.is_not(None)]
    if hes_vendor and hes_vendor.strip():
        predicates.append(func.lower(BatchManifestRecord.hes_vendor) == hes_vendor.strip().lower())
    if batch_id and batch_id.strip():
        predicates.append(BatchManifestRecord.id == batch_id.strip())
    if source_connection_id and source_connection_id.strip():
        predicates.append(BatchManifestRecord.source_connection_id == source_connection_id.strip())
    return predicates


def _build_batch_predicates(
    *,
    status: BatchStatus | str | None = None,
    hes_vendor: str | None = None,
    correlation_id: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if status is not None:
        status_val = status.value if isinstance(status, BatchStatus) else status.strip().upper()
        if status_val:
            predicates.append(BatchManifestRecord.status == status_val)
    if hes_vendor and hes_vendor.strip():
        predicates.append(func.lower(BatchManifestRecord.hes_vendor) == hes_vendor.strip().lower())
    if correlation_id and correlation_id.strip():
        predicates.append(BatchManifestRecord.correlation_id == correlation_id.strip())
    safe_from = require_aware_utc(from_utc, field_name="from_utc")
    safe_to = require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(BatchManifestRecord.received_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(BatchManifestRecord.received_at_utc <= safe_to)
    return predicates


def _build_extraction_predicates(
    *,
    status: ExtractionJobStatus | str | None = None,
    requested_by_system: str | None = None,
    hes_vendor: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if status is not None:
        status_val = (
            status.value if isinstance(status, ExtractionJobStatus) else status.strip().upper()
        )
        if status_val:
            predicates.append(ExtractionJobRecord.status == status_val)
    if requested_by_system and requested_by_system.strip():
        predicates.append(
            func.lower(ExtractionJobRecord.requested_by_system)
            == requested_by_system.strip().lower()
        )
    if hes_vendor and hes_vendor.strip():
        predicates.append(
            exists(
                select(ExtractionSliceRecord.id).where(
                    ExtractionSliceRecord.job_id == ExtractionJobRecord.id,
                    func.lower(ExtractionSliceRecord.hes_vendor) == hes_vendor.strip().lower(),
                )
            )
        )
    safe_from = require_aware_utc(from_utc, field_name="from_utc")
    safe_to = require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(ExtractionJobRecord.created_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(ExtractionJobRecord.created_at_utc <= safe_to)
    return predicates


class _OpsBatchesExtractionsMixin(_OpsReadBase):
    """Read-only queries for BatchManifests, Silver batches, and ExtractionJobs/Slices."""

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[BatchManifest, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        predicates = _build_batch_predicates(
            status=status,
            hes_vendor=hes_vendor,
            correlation_id=correlation_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(BatchManifestRecord)
            .where(*predicates)
            .order_by(desc(BatchManifestRecord.received_at_utc), desc(BatchManifestRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(batch_manifest_to_domain(r) for r in rows)

    async def count_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_batch_predicates(
            status=status,
            hes_vendor=hes_vendor,
            correlation_id=correlation_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(BatchManifestRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def list_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[BatchManifest, ...]:
        cleaned = list(dict.fromkeys(b.strip() for b in batch_ids if b.strip()))
        if not cleaned:
            return ()
        found: list[BatchManifest] = []
        for idx in range(0, len(cleaned), SERIAL_CHUNK_SIZE):
            chunk = cleaned[idx : idx + SERIAL_CHUNK_SIZE]
            stmt = (
                select(BatchManifestRecord)
                .where(BatchManifestRecord.id.in_(chunk))
                .order_by(desc(BatchManifestRecord.received_at_utc), desc(BatchManifestRecord.id))
            )
            rows = (await self._session.execute(stmt)).scalars().all()
            found.extend(batch_manifest_to_domain(r) for r in rows)
        found.sort(key=lambda b: (b.received_at_utc, b.id), reverse=True)
        return tuple(found)

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> tuple[BatchManifest, ...]:
        """Return Silver-materialized BatchManifests ordered newest-first."""
        safe_limit, safe_offset = validate_pagination(limit, offset)
        predicates = _build_silver_batch_predicates(
            hes_vendor=hes_vendor,
            batch_id=batch_id,
            source_connection_id=source_connection_id,
        )
        stmt = (
            select(BatchManifestRecord)
            .where(*predicates)
            .order_by(desc(BatchManifestRecord.received_at_utc), desc(BatchManifestRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(batch_manifest_to_domain(r) for r in rows)

    async def count_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_silver_batch_predicates(
            hes_vendor=hes_vendor,
            batch_id=batch_id,
            source_connection_id=source_connection_id,
        )
        stmt = select(func.count(BatchManifestRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def list_extraction_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[ExtractionJob, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        predicates = _build_extraction_predicates(
            status=status,
            requested_by_system=requested_by_system,
            hes_vendor=hes_vendor,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(ExtractionJobRecord)
            .where(*predicates)
            .order_by(desc(ExtractionJobRecord.created_at_utc), desc(ExtractionJobRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(extraction_job_to_domain(r) for r in rows)

    async def count_extraction_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_extraction_predicates(
            status=status,
            requested_by_system=requested_by_system,
            hes_vendor=hes_vendor,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(ExtractionJobRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_extraction_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        record = await self._session.get(ExtractionSliceRecord, slice_id)
        return None if record is None else extraction_slice_to_domain(record)
