"""Explicit SQLAlchemy Data Mapper repository for MDM ExtractionJob and ExtractionSlice tracking."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import Select, and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    ALLOWED_EXTRACTION_SLICE_TRANSITIONS,
    TERMINAL_EXTRACTION_JOB_STATUSES,
    DeliveryMode,
    DomainError,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    Result,
)
from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from database.models import ExtractionJobRecord, ExtractionSliceRecord
from database.repositories._validation import validate_aware_utc

_MAX_SLICE_WINDOW_LIMIT = 2000
_SLICE_INSERT_CHUNK_SIZE = 1000


def extraction_job_to_domain(record: ExtractionJobRecord) -> ExtractionJob:
    return ExtractionJob(
        id=record.id,
        correlation_id=record.correlation_id,
        temporal_workflow_id=record.temporal_workflow_id,
        requested_by_system=record.requested_by_system,
        range_start_utc=record.range_start_utc,
        range_end_utc=record.range_end_utc,
        delivery_mode=DeliveryMode(record.delivery_mode),
        total_slices=record.total_slices,
        completed_slices=record.completed_slices,
        failed_slices=record.failed_slices,
        status=ExtractionJobStatus(record.status),
        created_at_utc=record.created_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def extraction_job_to_record(job: ExtractionJob) -> ExtractionJobRecord:
    return ExtractionJobRecord(
        id=job.id.strip(),
        correlation_id=job.correlation_id.strip(),
        temporal_workflow_id=job.temporal_workflow_id.strip(),
        requested_by_system=job.requested_by_system.strip(),
        range_start_utc=job.range_start_utc.astimezone(UTC),
        range_end_utc=job.range_end_utc.astimezone(UTC),
        delivery_mode=job.delivery_mode.value,
        total_slices=job.total_slices,
        completed_slices=job.completed_slices,
        failed_slices=job.failed_slices,
        status=job.status.value,
        created_at_utc=job.created_at_utc.astimezone(UTC),
        completed_at_utc=(
            job.completed_at_utc.astimezone(UTC) if job.completed_at_utc is not None else None
        ),
    )


def extraction_slice_to_domain(record: ExtractionSliceRecord) -> ExtractionSlice:
    return ExtractionSlice(
        id=record.id,
        job_id=record.job_id,
        hes_vendor=record.hes_vendor,
        hes_endpoint_key=record.hes_endpoint_key,
        slice_start_utc=record.slice_start_utc,
        slice_end_utc=record.slice_end_utc,
        meter_count=record.meter_count,
        status=ExtractionSliceStatus(record.status),
        batch_manifest_id=record.batch_manifest_id,
        last_error_code=record.last_error_code,
        last_error_detail=record.last_error_detail,
        dispatched_at_utc=record.dispatched_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def extraction_slice_to_record(item: ExtractionSlice) -> ExtractionSliceRecord:
    return ExtractionSliceRecord(
        id=item.id.strip(),
        job_id=item.job_id.strip(),
        hes_vendor=item.hes_vendor.strip().lower(),
        hes_endpoint_key=item.hes_endpoint_key.strip(),
        slice_start_utc=item.slice_start_utc.astimezone(UTC),
        slice_end_utc=item.slice_end_utc.astimezone(UTC),
        meter_count=item.meter_count,
        status=item.status.value,
        batch_manifest_id=(
            item.batch_manifest_id.strip()
            if item.batch_manifest_id and item.batch_manifest_id.strip()
            else None
        ),
        last_error_code=item.last_error_code,
        last_error_detail=item.last_error_detail,
        dispatched_at_utc=(
            item.dispatched_at_utc.astimezone(UTC) if item.dispatched_at_utc is not None else None
        ),
        completed_at_utc=(
            item.completed_at_utc.astimezone(UTC) if item.completed_at_utc is not None else None
        ),
    )


def _validate_extraction_job(job: ExtractionJob) -> DomainError | None:
    if (
        not job.id.strip()
        or not job.correlation_id.strip()
        or not job.temporal_workflow_id.strip()
        or not job.requested_by_system.strip()
    ):
        return DomainError(
            code="INVALID_EXTRACTION_JOB",
            message="ExtractionJob id, correlation_id, temporal_workflow_id, and requested_by_system must be non-empty.",
            remediation_hint="Provide non-blank job identifiers before persisting ExtractionJob.",
            retryable=False,
        )
    for name, ts in (
        ("range_start_utc", job.range_start_utc),
        ("range_end_utc", job.range_end_utc),
        ("created_at_utc", job.created_at_utc),
        ("completed_at_utc", job.completed_at_utc),
    ):
        if ts is not None:
            err = validate_aware_utc(ts, field_name=name)
            if err is not None:
                return err
    if job.range_end_utc.astimezone(UTC) < job.range_start_utc.astimezone(UTC):
        return DomainError(
            code="INVALID_TIME_RANGE",
            message="ExtractionJob.range_end_utc cannot precede range_start_utc.",
            remediation_hint="Ensure range_end_utc >= range_start_utc.",
            retryable=False,
        )
    if (
        job.total_slices < 0
        or job.completed_slices < 0
        or job.failed_slices < 0
        or (job.completed_slices + job.failed_slices) > job.total_slices
    ):
        return DomainError(
            code="INVALID_EXTRACTION_JOB_COUNTS",
            message="Slice counts must be non-negative and completed + failed <= total_slices.",
            remediation_hint="Verify completed_slices + failed_slices does not exceed total_slices.",
            retryable=False,
        )
    if job.status is ExtractionJobStatus.RUNNING and job.completed_at_utc is not None:
        return DomainError(
            code="INVALID_EXTRACTION_JOB_STATE",
            message="RUNNING ExtractionJob must not set completed_at_utc.",
            remediation_hint="Leave completed_at_utc=None while ExtractionJob is RUNNING.",
            retryable=False,
        )
    if job.status in TERMINAL_EXTRACTION_JOB_STATUSES and job.completed_at_utc is None:
        return DomainError(
            code="INVALID_EXTRACTION_JOB_STATE",
            message=f"Terminal ExtractionJob status '{job.status.value}' requires completed_at_utc.",
            remediation_hint="Provide a timezone-aware completed_at_utc when finalizing an ExtractionJob.",
            retryable=False,
        )
    return None


def _validate_extraction_slice(item: ExtractionSlice) -> DomainError | None:
    if (
        not item.id.strip()
        or not item.job_id.strip()
        or not item.hes_vendor.strip()
        or not item.hes_endpoint_key.strip()
    ):
        return DomainError(
            code="INVALID_EXTRACTION_SLICE",
            message="ExtractionSlice id, job_id, hes_vendor, and hes_endpoint_key must be non-empty.",
            remediation_hint="Provide non-blank slice identifiers before persisting ExtractionSlice.",
            retryable=False,
        )
    if item.meter_count < 0:
        return DomainError(
            code="INVALID_EXTRACTION_SLICE",
            message="ExtractionSlice.meter_count must be >= 0.",
            remediation_hint="Provide a non-negative meter_count.",
            retryable=False,
        )
    for name, ts in (
        ("slice_start_utc", item.slice_start_utc),
        ("slice_end_utc", item.slice_end_utc),
        ("dispatched_at_utc", item.dispatched_at_utc),
        ("completed_at_utc", item.completed_at_utc),
    ):
        if ts is not None:
            err = validate_aware_utc(ts, field_name=name)
            if err is not None:
                return err
    if item.slice_end_utc.astimezone(UTC) < item.slice_start_utc.astimezone(UTC):
        return DomainError(
            code="INVALID_TIME_RANGE",
            message="ExtractionSlice.slice_end_utc cannot precede slice_start_utc.",
            remediation_hint="Ensure slice_end_utc >= slice_start_utc.",
            retryable=False,
        )
    is_terminal_slice = item.status in (
        ExtractionSliceStatus.DELIVERED,
        ExtractionSliceStatus.FAILED,
    )
    if is_terminal_slice and item.completed_at_utc is None:
        return DomainError(
            code="INVALID_EXTRACTION_SLICE_STATE",
            message=f"Terminal ExtractionSlice status '{item.status.value}' requires completed_at_utc.",
            remediation_hint="Set completed_at_utc when persisting a DELIVERED or FAILED slice.",
            retryable=False,
        )
    if not is_terminal_slice and item.completed_at_utc is not None:
        return DomainError(
            code="INVALID_EXTRACTION_SLICE_STATE",
            message=f"Non-terminal ExtractionSlice status '{item.status.value}' must not set completed_at_utc.",
            remediation_hint="Leave completed_at_utc=None for PENDING/DISPATCHED/RECEIVED slices.",
            retryable=False,
        )
    return None


def build_open_slices_window_stmt(
    *,
    hes_vendor: str,
    hes_endpoint_key: str,
    window_start_utc: datetime,
    window_end_utc: datetime,
    limit: int = 500,
) -> Select[ExtractionSliceRecord]:
    for name, ts in (("window_start_utc", window_start_utc), ("window_end_utc", window_end_utc)):
        if ts.tzinfo is None or ts.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware UTC")
    start_norm = window_start_utc.astimezone(UTC)
    end_norm = window_end_utc.astimezone(UTC)
    if end_norm < start_norm:
        raise ValueError("window_end_utc must be >= window_start_utc")
    if isinstance(limit, bool) or limit <= 0 or limit > _MAX_SLICE_WINDOW_LIMIT:
        raise ValueError(f"limit must be an int between 1 and {_MAX_SLICE_WINDOW_LIMIT}")

    if start_norm < end_norm:
        overlap_clause = or_(
            and_(
                ExtractionSliceRecord.slice_start_utc < end_norm,
                ExtractionSliceRecord.slice_end_utc > start_norm,
            ),
            and_(
                ExtractionSliceRecord.slice_start_utc == ExtractionSliceRecord.slice_end_utc,
                ExtractionSliceRecord.slice_start_utc >= start_norm,
                ExtractionSliceRecord.slice_start_utc <= end_norm,
            ),
        )
    else:
        overlap_clause = and_(
            ExtractionSliceRecord.slice_start_utc <= start_norm,
            ExtractionSliceRecord.slice_end_utc >= end_norm,
        )

    return (
        select(ExtractionSliceRecord)
        .where(
            ExtractionSliceRecord.hes_vendor == hes_vendor.strip().lower(),
            ExtractionSliceRecord.hes_endpoint_key == hes_endpoint_key.strip(),
            ExtractionSliceRecord.status.in_(
                (
                    ExtractionSliceStatus.PENDING.value,
                    ExtractionSliceStatus.DISPATCHED.value,
                )
            ),
            overlap_clause,
        )
        .order_by(ExtractionSliceRecord.slice_start_utc.asc(), ExtractionSliceRecord.id.asc())
        .limit(limit)
    )


def apply_slice_status_update(
    record: ExtractionSliceRecord,
    *,
    status: ExtractionSliceStatus,
    batch_manifest_id: str | None,
    error_code: str | None,
    error_detail: str | None,
    updated_at_utc: datetime | None,
) -> DomainError | None:
    """Validate and apply an ExtractionSlice status transition onto an ORM record."""
    if updated_at_utc is not None:
        ts_err = validate_aware_utc(updated_at_utc, field_name="updated_at_utc")
        if ts_err is not None:
            return ts_err

    current = ExtractionSliceStatus(record.status)
    clean_batch_id = (
        batch_manifest_id.strip() if batch_manifest_id and batch_manifest_id.strip() else None
    )

    if current is ExtractionSliceStatus.DELIVERED:
        if status is ExtractionSliceStatus.DELIVERED and (
            clean_batch_id is None or clean_batch_id == record.batch_manifest_id
        ):
            return None
        return DomainError(
            code="INVALID_EXTRACTION_SLICE_TRANSITION",
            message=(
                f"Cannot transition terminal DELIVERED slice '{record.id}' to '{status.value}'."
            ),
            remediation_hint="DELIVERED slices are immutable once acknowledged by MDM.",
        )

    if current is ExtractionSliceStatus.RECEIVED and status is ExtractionSliceStatus.RECEIVED:
        if clean_batch_id is None or clean_batch_id == record.batch_manifest_id:
            return None
        return DomainError(
            code="INVALID_EXTRACTION_SLICE_TRANSITION",
            message=(
                f"Cannot rebind RECEIVED slice '{record.id}' to a different batch_manifest_id."
            ),
            remediation_hint="Preserve the existing batch_manifest_id on idempotent RECEIVED retries.",
            retryable=False,
        )

    if status not in ALLOWED_EXTRACTION_SLICE_TRANSITIONS[current]:
        return DomainError(
            code="INVALID_EXTRACTION_SLICE_TRANSITION",
            message=(
                f"Illegal ExtractionSlice transition from '{current.value}' to '{status.value}'."
            ),
            remediation_hint="Follow PENDING -> DISPATCHED -> RECEIVED -> DELIVERED/FAILED.",
            retryable=False,
        )

    effective_ts = (updated_at_utc or datetime.now(UTC)).astimezone(UTC)
    record.status = status.value
    if clean_batch_id is not None:
        record.batch_manifest_id = clean_batch_id
    if status is ExtractionSliceStatus.DISPATCHED:
        record.dispatched_at_utc = effective_ts
        record.completed_at_utc = None
    elif status is ExtractionSliceStatus.RECEIVED:
        record.completed_at_utc = None
    elif status is ExtractionSliceStatus.DELIVERED:
        record.last_error_code = None
        record.last_error_detail = None
        record.completed_at_utc = effective_ts
    elif status is ExtractionSliceStatus.FAILED:
        record.last_error_code = error_code
        record.last_error_detail = error_detail
        record.completed_at_utc = effective_ts
    return None


class SqlAlchemyExtractionJobRepository(ExtractionJobRepositoryPort):
    """PostgreSQL repository for parent MDM ExtractionJob and per-HES ExtractionSlice tracking."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]:
        err = _validate_extraction_job(job)
        if err is not None:
            return Result.fail(err)

        job_id = job.id.strip()
        stmt = (
            select(ExtractionJobRecord)
            .where(ExtractionJobRecord.id == job_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (await self._session.execute(stmt)).scalar_one_or_none()
                if existing is None:
                    record = extraction_job_to_record(job)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(extraction_job_to_domain(record))

                # Protect immutable identity & scope fields from drift on update.
                if (
                    existing.correlation_id != job.correlation_id.strip()
                    or existing.temporal_workflow_id != job.temporal_workflow_id.strip()
                    or existing.requested_by_system != job.requested_by_system.strip()
                    or existing.delivery_mode != job.delivery_mode.value
                    or existing.range_start_utc.astimezone(UTC)
                    != job.range_start_utc.astimezone(UTC)
                    or existing.range_end_utc.astimezone(UTC) != job.range_end_utc.astimezone(UTC)
                ):
                    return Result.fail(
                        DomainError(
                            code="IMMUTABLE_EXTRACTION_JOB_FIELD",
                            message=f"Cannot mutate immutable identity/window fields on ExtractionJob '{job_id}'.",
                            remediation_hint=(
                                "Preserve correlation_id, workflow_id, system, delivery_mode, "
                                "range_start_utc, and range_end_utc."
                            ),
                            retryable=False,
                        )
                    )
                existing_status = ExtractionJobStatus(existing.status)
                if existing_status in TERMINAL_EXTRACTION_JOB_STATUSES:
                    incoming_completed = (
                        job.completed_at_utc.astimezone(UTC)
                        if job.completed_at_utc is not None
                        else None
                    )
                    existing_completed = (
                        existing.completed_at_utc.astimezone(UTC)
                        if existing.completed_at_utc is not None
                        else None
                    )
                    if (
                        job.status is existing_status
                        and existing.total_slices == job.total_slices
                        and existing.completed_slices == job.completed_slices
                        and existing.failed_slices == job.failed_slices
                        and existing_completed == incoming_completed
                    ):
                        return Result.ok(extraction_job_to_domain(existing))
                    return Result.fail(
                        DomainError(
                            code="INVALID_EXTRACTION_JOB_TRANSITION",
                            message=(
                                f"Cannot mutate terminal ExtractionJob '{job_id}' "
                                f"from '{existing_status.value}' to '{job.status.value}'."
                            ),
                            remediation_hint="Terminal ExtractionJob records are immutable once finalized.",
                            retryable=False,
                        )
                    )

                existing.total_slices = job.total_slices
                existing.completed_slices = job.completed_slices
                existing.failed_slices = job.failed_slices
                existing.status = job.status.value
                existing.completed_at_utc = (
                    job.completed_at_utc.astimezone(UTC)
                    if job.completed_at_utc is not None
                    else None
                )
                await self._session.flush()
                return Result.ok(extraction_job_to_domain(existing))
        except DuplicateEntityError as exc:
            return Result.fail(
                DomainError(
                    code="DUPLICATE_EXTRACTION_JOB",
                    message=(
                        f"ExtractionJob conflict on constraint '{exc.constraint_name}' "
                        f"for correlation_id='{job.correlation_id.strip()}'."
                    ),
                    remediation_hint="Query existing job by correlation_id for idempotent reuse.",
                )
            )

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None:
        cleaned = job_id.strip()
        if not cleaned:
            return None
        stmt = select(ExtractionJobRecord).where(ExtractionJobRecord.id == cleaned)
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else extraction_job_to_domain(row)

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None:
        cleaned = correlation_id.strip()
        if not cleaned:
            return None
        stmt = select(ExtractionJobRecord).where(ExtractionJobRecord.correlation_id == cleaned)
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else extraction_job_to_domain(row)

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]:
        cleaned = job_id.strip()
        if not cleaned:
            return ()
        stmt = (
            select(ExtractionSliceRecord)
            .where(ExtractionSliceRecord.job_id == cleaned)
            .order_by(ExtractionSliceRecord.slice_start_utc.asc(), ExtractionSliceRecord.id.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(extraction_slice_to_domain(row) for row in rows)

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        cleaned = slice_id.strip()
        if not cleaned:
            return None
        row = await self._session.get(ExtractionSliceRecord, cleaned)
        return None if row is None else extraction_slice_to_domain(row)

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]:
        if not slices:
            return Result.ok(())
        seen_ids: set[str] = set()
        for item in slices:
            err = _validate_extraction_slice(item)
            if err is not None:
                return Result.fail(err)
            clean_id = item.id.strip()
            if clean_id in seen_ids:
                return Result.fail(
                    DomainError(
                        code="DUPLICATE_EXTRACTION_SLICE",
                        message=f"Duplicate slice id '{clean_id}' inside save_slices batch.",
                        remediation_hint="Deduplicate ExtractionSlice IDs before calling save_slices().",
                        retryable=False,
                    )
                )
            seen_ids.add(clean_id)

        records = [extraction_slice_to_record(item) for item in slices]
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                for idx in range(0, len(records), _SLICE_INSERT_CHUNK_SIZE):
                    self._session.add_all(records[idx : idx + _SLICE_INSERT_CHUNK_SIZE])
                    await self._session.flush()
        except DuplicateEntityError as exc:
            return Result.fail(
                DomainError(
                    code="DUPLICATE_EXTRACTION_SLICE",
                    message=f"ExtractionSlice unique conflict ({exc.constraint_name}).",
                    remediation_hint="Load existing slices via list_slices_by_job_id() on retry.",
                )
            )
        except ForeignKeyViolationError as exc:
            return Result.fail(
                DomainError(
                    code="EXTRACTION_SLICE_FOREIGN_KEY_VIOLATION",
                    message=f"ExtractionSlice foreign key violation ({exc.constraint_name}).",
                    remediation_hint="Persist parent ExtractionJob before saving slices.",
                )
            )
        return Result.ok(tuple(extraction_slice_to_domain(rec) for rec in records))

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]:
        clean_id = slice_id.strip()
        if not clean_id:
            return Result.fail(
                DomainError(
                    code="INVALID_EXTRACTION_SLICE",
                    message="slice_id must be non-empty.",
                    remediation_hint="Provide a non-blank ExtractionSlice ID to update.",
                    retryable=False,
                )
            )
        stmt = (
            select(ExtractionSliceRecord)
            .where(ExtractionSliceRecord.id == clean_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (await self._session.execute(stmt)).scalar_one_or_none()
                if existing is None:
                    return Result.fail(
                        DomainError(
                            code="EXTRACTION_SLICE_NOT_FOUND",
                            message=f"ExtractionSlice '{clean_id}' does not exist.",
                            remediation_hint="Persist slices via save_slices() before updating slice status.",
                        )
                    )
                trans_err = apply_slice_status_update(
                    existing,
                    status=status,
                    batch_manifest_id=batch_manifest_id,
                    error_code=error_code,
                    error_detail=error_detail,
                    updated_at_utc=updated_at_utc,
                )
                if trans_err is not None:
                    return Result.fail(trans_err)
                await self._session.flush()
                return Result.ok(extraction_slice_to_domain(existing))
        except ForeignKeyViolationError as exc:
            return Result.fail(
                DomainError(
                    code="BATCH_MANIFEST_NOT_FOUND",
                    message=f"Referenced batch_manifest_id does not exist ({exc.constraint_name}).",
                    remediation_hint="Persist BatchManifest before linking it to ExtractionSlice.",
                )
            )

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]:
        stmt = build_open_slices_window_stmt(
            hes_vendor=hes_vendor,
            hes_endpoint_key=hes_endpoint_key,
            window_start_utc=window_start_utc,
            window_end_utc=window_end_utc,
            limit=limit,
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(extraction_slice_to_domain(row) for row in rows)
