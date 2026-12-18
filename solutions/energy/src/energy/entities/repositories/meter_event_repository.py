"""Explicit SQLAlchemy Data Mapper repository for canonical IEC 61968-9 MeterEvents."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from sqlalchemy import Update, and_, case, func, or_, select, update
from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy.entities.models import (
    MeterEvent,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.entities.repositories._validation import validate_aware_utc
from energy.entities.tables import MeterEventRecord
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    ReadOnlyJsonValue,
    Result,
    ValidationError,
    unfreeze_json_mapping,
)

_MAX_SWEEP_LIMIT = 2000
_UPSERT_CHUNK_SIZE = 1000
_ID_LIST_CHUNK_SIZE = 5000

_SEVERITY_RANK: dict[MeterEventSeverity, int] = {
    MeterEventSeverity.SINGLE_METER: 1,
    MeterEventSeverity.TRANSFORMER: 2,
    MeterEventSeverity.FEEDER: 3,
}


class _MeterEventIdentityConflictError(Exception):
    """Internal control exception used solely to roll back savepoints on identity conflicts."""


def _strip_optional(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _unfreeze_optional_details(
    details: Mapping[str, ReadOnlyJsonValue] | None,
) -> JsonDict | None:
    if details is None:
        return None
    return unfreeze_json_mapping(details)


def _merge_details(
    existing: Mapping[str, ReadOnlyJsonValue] | None,
    incoming: Mapping[str, ReadOnlyJsonValue] | None,
) -> JsonDict | None:
    if existing is None and incoming is None:
        return None
    if existing is None:
        return _unfreeze_optional_details(incoming)
    if incoming is None:
        return _unfreeze_optional_details(existing)
    merged = unfreeze_json_mapping(existing)
    merged.update(unfreeze_json_mapping(incoming))
    return merged


def meter_event_to_domain(record: MeterEventRecord) -> MeterEvent:
    return MeterEvent(
        id=record.id,
        external_event_id=record.external_event_id,
        meter_serial=record.meter_serial,
        hes_vendor=record.hes_vendor,
        event_category=MeterEventCategory(record.event_category),
        severity=MeterEventSeverity(record.severity),
        status=MeterEventStatus(record.status),
        detected_at_utc=record.detected_at_utc,
        event_type_code=record.event_type_code,
        service_point_id=record.service_point_id,
        transformer_id=record.transformer_id,
        feeder_id=record.feeder_id,
        details_json=record.details_json,
        escalation_group_workflow_id=record.escalation_group_workflow_id,
        escalation_lease_expires_at_utc=record.escalation_lease_expires_at_utc,
        escalated_at_utc=record.escalated_at_utc,
        resolved_at_utc=record.resolved_at_utc,
    )


def meter_event_to_record(event: MeterEvent) -> MeterEventRecord:
    return MeterEventRecord(
        id=event.id.strip(),
        external_event_id=event.external_event_id.strip(),
        meter_serial=event.meter_serial.strip(),
        event_category=event.event_category.value,
        event_type_code=_strip_optional(event.event_type_code),
        service_point_id=_strip_optional(event.service_point_id),
        transformer_id=_strip_optional(event.transformer_id),
        feeder_id=_strip_optional(event.feeder_id),
        hes_vendor=event.hes_vendor.strip().lower(),
        severity=event.severity.value,
        status=event.status.value,
        details_json=_unfreeze_optional_details(event.details_json),
        escalation_group_workflow_id=_strip_optional(event.escalation_group_workflow_id),
        escalation_lease_expires_at_utc=(
            event.escalation_lease_expires_at_utc.astimezone(UTC)
            if event.escalation_lease_expires_at_utc is not None
            else None
        ),
        detected_at_utc=event.detected_at_utc.astimezone(UTC),
        escalated_at_utc=(
            event.escalated_at_utc.astimezone(UTC) if event.escalated_at_utc is not None else None
        ),
        resolved_at_utc=(
            event.resolved_at_utc.astimezone(UTC) if event.resolved_at_utc is not None else None
        ),
    )


def _normalize_meter_event(rec: MeterEvent) -> MeterEvent:
    return MeterEvent(
        id=rec.id.strip(),
        external_event_id=rec.external_event_id.strip(),
        meter_serial=rec.meter_serial.strip(),
        hes_vendor=rec.hes_vendor.strip().lower(),
        event_category=rec.event_category,
        severity=rec.severity,
        status=rec.status,
        detected_at_utc=rec.detected_at_utc.astimezone(UTC),
        event_type_code=_strip_optional(rec.event_type_code),
        service_point_id=_strip_optional(rec.service_point_id),
        transformer_id=_strip_optional(rec.transformer_id),
        feeder_id=_strip_optional(rec.feeder_id),
        details_json=_unfreeze_optional_details(rec.details_json),
        escalation_group_workflow_id=_strip_optional(rec.escalation_group_workflow_id),
        escalation_lease_expires_at_utc=(
            rec.escalation_lease_expires_at_utc.astimezone(UTC)
            if rec.escalation_lease_expires_at_utc is not None
            else None
        ),
        escalated_at_utc=(
            rec.escalated_at_utc.astimezone(UTC) if rec.escalated_at_utc is not None else None
        ),
        resolved_at_utc=(
            rec.resolved_at_utc.astimezone(UTC) if rec.resolved_at_utc is not None else None
        ),
    )


def deduplicate_meter_event_batch(
    records: Sequence[MeterEvent],
) -> Result[list[MeterEvent], DomainError]:
    """Merge duplicate external_event_id rows deterministically to prevent PG SQLSTATE 21000 & 40P01.

    Rejects cross-category, cross-meter, or cross-vendor collisions for the same external_event_id,
    freezes RESOLVED rows against mutation (symmetrically regardless of batch order), merges
    details_json non-destructively, preserves highest severity (FEEDER > TRANSFORMER > SINGLE_METER),
    retains earliest detected_at_utc, and returns rows sorted by external_event_id for deadlock-free
    lock ordering.
    """
    merged: dict[str, MeterEvent] = {}
    for rec in records:
        normalized = _normalize_meter_event(rec)
        key = normalized.external_event_id
        existing = merged.get(key)
        if existing is None:
            merged[key] = normalized
            continue

        if (
            existing.event_category is not normalized.event_category
            or existing.meter_serial != normalized.meter_serial
            or existing.hes_vendor != normalized.hes_vendor
        ):
            return Result.fail(
                ConflictError(
                    code="METER_EVENT_IDENTITY_CONFLICT",
                    message=(
                        f"Conflicting event identity for external_event_id '{key}': "
                        f"existing=({existing.event_category.value}, {existing.meter_serial}, {existing.hes_vendor}) "
                        f"vs incoming=({normalized.event_category.value}, {normalized.meter_serial}, {normalized.hes_vendor})."
                    ),
                    remediation_hint=(
                        "Ensure external_event_id is unique per (event_category, meter_serial, hes_vendor)."
                    ),
                )
            )

        if existing.status is MeterEventStatus.RESOLVED:
            # IEEE 1366 immutability: RESOLVED audit records are frozen across all mutable columns.
            continue
        if normalized.status is MeterEventStatus.RESOLVED:
            # Order-independent symmetry: a RESOLVED snapshot wins over non-resolved duplicates.
            merged[key] = normalized
            continue

        higher_sev = (
            normalized.severity
            if _SEVERITY_RANK[normalized.severity] > _SEVERITY_RANK[existing.severity]
            else existing.severity
        )
        earliest_ts = min(existing.detected_at_utc, normalized.detected_at_utc)
        merged[key] = MeterEvent(
            id=existing.id,
            external_event_id=key,
            meter_serial=existing.meter_serial,
            hes_vendor=existing.hes_vendor,
            event_category=existing.event_category,
            severity=higher_sev,
            status=existing.status,
            detected_at_utc=earliest_ts,
            event_type_code=normalized.event_type_code or existing.event_type_code,
            service_point_id=normalized.service_point_id or existing.service_point_id,
            transformer_id=normalized.transformer_id or existing.transformer_id,
            feeder_id=normalized.feeder_id or existing.feeder_id,
            details_json=_merge_details(existing.details_json, normalized.details_json),
            escalation_group_workflow_id=existing.escalation_group_workflow_id,
            escalation_lease_expires_at_utc=existing.escalation_lease_expires_at_utc,
            escalated_at_utc=existing.escalated_at_utc,
            resolved_at_utc=existing.resolved_at_utc,
        )
    return Result.ok(sorted(merged.values(), key=lambda rec: rec.external_event_id))


def _build_upsert_stmt_for_deduped(deduped: Sequence[MeterEvent]) -> PgInsert:
    rows = [
        {
            "id": rec.id,
            "external_event_id": rec.external_event_id,
            "meter_serial": rec.meter_serial,
            "event_category": rec.event_category.value,
            "event_type_code": rec.event_type_code,
            "service_point_id": rec.service_point_id,
            "transformer_id": rec.transformer_id,
            "feeder_id": rec.feeder_id,
            "hes_vendor": rec.hes_vendor,
            "severity": rec.severity.value,
            "status": rec.status.value,
            "details_json": _unfreeze_optional_details(rec.details_json),
            "escalation_group_workflow_id": rec.escalation_group_workflow_id,
            "escalation_lease_expires_at_utc": rec.escalation_lease_expires_at_utc,
            "detected_at_utc": rec.detected_at_utc,
            "escalated_at_utc": rec.escalated_at_utc,
            "resolved_at_utc": rec.resolved_at_utc,
        }
        for rec in deduped
    ]
    base = pg_insert(MeterEventRecord).values(rows)
    is_resolved = MeterEventRecord.status == MeterEventStatus.RESOLVED.value
    incoming_rank = case(
        (base.excluded.severity == MeterEventSeverity.FEEDER.value, 3),
        (base.excluded.severity == MeterEventSeverity.TRANSFORMER.value, 2),
        else_=1,
    )
    existing_rank = case(
        (MeterEventRecord.severity == MeterEventSeverity.FEEDER.value, 3),
        (MeterEventRecord.severity == MeterEventSeverity.TRANSFORMER.value, 2),
        else_=1,
    )
    monotonic_severity = case(
        (is_resolved, MeterEventRecord.severity),
        (incoming_rank > existing_rank, base.excluded.severity),
        else_=MeterEventRecord.severity,
    )
    merged_details = case(
        (is_resolved, MeterEventRecord.details_json),
        (base.excluded.details_json.is_(None), MeterEventRecord.details_json),
        (MeterEventRecord.details_json.is_(None), base.excluded.details_json),
        else_=MeterEventRecord.details_json.op("||")(base.excluded.details_json),
    )
    return base.on_conflict_do_update(
        index_elements=["external_event_id"],
        set_={
            "event_type_code": case(
                (is_resolved, MeterEventRecord.event_type_code),
                else_=func.coalesce(
                    base.excluded.event_type_code, MeterEventRecord.event_type_code
                ),
            ),
            "service_point_id": case(
                (is_resolved, MeterEventRecord.service_point_id),
                else_=func.coalesce(
                    base.excluded.service_point_id, MeterEventRecord.service_point_id
                ),
            ),
            "transformer_id": case(
                (is_resolved, MeterEventRecord.transformer_id),
                else_=func.coalesce(base.excluded.transformer_id, MeterEventRecord.transformer_id),
            ),
            "feeder_id": case(
                (is_resolved, MeterEventRecord.feeder_id),
                else_=func.coalesce(base.excluded.feeder_id, MeterEventRecord.feeder_id),
            ),
            "details_json": merged_details,
            "severity": monotonic_severity,
            "detected_at_utc": case(
                (is_resolved, MeterEventRecord.detected_at_utc),
                else_=func.least(MeterEventRecord.detected_at_utc, base.excluded.detected_at_utc),
            ),
        },
        where=and_(
            MeterEventRecord.event_category == base.excluded.event_category,
            MeterEventRecord.meter_serial == base.excluded.meter_serial,
            MeterEventRecord.hes_vendor == base.excluded.hes_vendor,
        ),
    )


def build_meter_event_bulk_upsert_stmt(
    records: Sequence[MeterEvent],
) -> Result[PgInsert, DomainError]:
    """Single round-trip PostgreSQL INSERT ... ON CONFLICT DO UPDATE with identity & RESOLVED guards."""
    if not records:
        return Result.fail(
            ValidationError(
                code="EMPTY_METER_EVENT_BATCH",
                message="Cannot build bulk upsert statement for an empty MeterEvent batch.",
                remediation_hint="Pass at least one MeterEvent record.",
            )
        )
    deduped_res = deduplicate_meter_event_batch(records)
    if deduped_res.is_err:
        return Result.fail(deduped_res.unwrap_err())
    return Result.ok(_build_upsert_stmt_for_deduped(deduped_res.unwrap()))


def build_claim_overdue_meter_events_stmt(
    *,
    older_than_utc: datetime,
    escalation_workflow_id: str,
    now_utc: datetime,
    lease_expires_at_utc: datetime,
    event_category: MeterEventCategory | None = None,
    limit: int,
) -> Update:
    """Single atomic PostgreSQL CTE claiming OPEN or lease-expired ESCALATING events via SKIP LOCKED."""
    if isinstance(limit, bool) or limit <= 0 or limit > _MAX_SWEEP_LIMIT:
        raise ValueError(f"limit must be an int between 1 and {_MAX_SWEEP_LIMIT}")
    cutoff = older_than_utc.astimezone(UTC)
    now_norm = now_utc.astimezone(UTC)
    lease_norm = lease_expires_at_utc.astimezone(UTC)

    where_clauses = [
        MeterEventRecord.status.in_(
            (MeterEventStatus.OPEN.value, MeterEventStatus.ESCALATING.value)
        ),
        MeterEventRecord.detected_at_utc <= cutoff,
        or_(
            MeterEventRecord.status == MeterEventStatus.OPEN.value,
            and_(
                MeterEventRecord.status == MeterEventStatus.ESCALATING.value,
                MeterEventRecord.escalation_lease_expires_at_utc <= now_norm,
            ),
        ),
    ]
    if event_category is not None:
        where_clauses.append(MeterEventRecord.event_category == event_category.value)

    candidate_ids = (
        select(MeterEventRecord.id)
        .where(*where_clauses)
        .order_by(MeterEventRecord.detected_at_utc.asc(), MeterEventRecord.id.asc())
        .limit(limit)
        .with_for_update(skip_locked=True)
        .cte("overdue_meter_event_candidates")
    )
    return (
        update(MeterEventRecord)
        .where(MeterEventRecord.id == candidate_ids.c.id)
        .values(
            status=MeterEventStatus.ESCALATING.value,
            escalation_group_workflow_id=escalation_workflow_id.strip(),
            escalation_lease_expires_at_utc=lease_norm,
        )
        .returning(MeterEventRecord)
    )


class SqlAlchemyMeterEventRepository(MeterEventRepositoryPort):
    """PostgreSQL repository for canonical MeterEvent micro-batch upserts and escalation sweeps."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
        cleaned = external_event_id.strip()
        if not cleaned:
            return None
        stmt = select(MeterEventRecord).where(MeterEventRecord.external_event_id == cleaned)
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else meter_event_to_domain(row)

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        if not records:
            return Result.ok(())
        for rec in records:
            err = rec.validate()
            if err is not None:
                return Result.fail(err)

        deduped_res = deduplicate_meter_event_batch(records)
        if deduped_res.is_err:
            return Result.fail(deduped_res.unwrap_err())
        deduped = deduped_res.unwrap()

        persisted_all: list[MeterEvent] = []
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                for idx in range(0, len(deduped), _UPSERT_CHUNK_SIZE):
                    chunk = deduped[idx : idx + _UPSERT_CHUNK_SIZE]
                    stmt = _build_upsert_stmt_for_deduped(chunk).returning(MeterEventRecord)
                    persisted = (
                        await self._session.scalars(
                            stmt, execution_options={"populate_existing": True}
                        )
                    ).all()
                    if len(persisted) != len(chunk):
                        raise _MeterEventIdentityConflictError()
                    persisted_all.extend(meter_event_to_domain(row) for row in persisted)
        except _MeterEventIdentityConflictError:
            return Result.fail(
                ConflictError(
                    code="METER_EVENT_IDENTITY_CONFLICT",
                    message=(
                        "One or more MeterEvent records conflicted with an existing external_event_id "
                        "owned by a different event_category, meter_serial, or hes_vendor."
                    ),
                    remediation_hint=(
                        "Ensure external_event_id values are scoped uniquely per "
                        "(event_category, meter_serial, hes_vendor)."
                    ),
                )
            )
        except DuplicateEntityError as exc:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_METER_EVENT_ID",
                    message=f"MeterEvent bulk upsert conflicted on unique key ({exc.constraint_name}).",
                    remediation_hint="Ensure distinct external_event_id records carry unique primary IDs.",
                )
            )
        return Result.ok(tuple(persisted_all))

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        wf_id = escalation_workflow_id.strip()
        if not wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow_id claiming overdue meter events.",
                )
            )
        for name, ts in (
            ("older_than_utc", older_than_utc),
            ("now_utc", now_utc),
            ("lease_expires_at_utc", lease_expires_at_utc),
        ):
            err = validate_aware_utc(ts, field_name=name)
            if err is not None:
                return Result.fail(err)
        if isinstance(limit, bool) or limit <= 0 or limit > _MAX_SWEEP_LIMIT:
            return Result.fail(
                ValidationError(
                    code="INVALID_LIMIT",
                    message=f"limit must be an integer between 1 and {_MAX_SWEEP_LIMIT}.",
                    remediation_hint=f"Pass a positive batch limit <= {_MAX_SWEEP_LIMIT}.",
                )
            )
        if lease_expires_at_utc.astimezone(UTC) <= now_utc.astimezone(UTC):
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_LEASE",
                    message="lease_expires_at_utc must be strictly greater than now_utc.",
                    remediation_hint="Provide a future UTC lease expiration timestamp.",
                )
            )

        stmt = build_claim_overdue_meter_events_stmt(
            older_than_utc=older_than_utc,
            escalation_workflow_id=wf_id,
            now_utc=now_utc,
            lease_expires_at_utc=lease_expires_at_utc,
            event_category=event_category,
            limit=limit,
        )
        async with self._session.begin_nested(), intercept_db_errors():
            rows = (
                await self._session.scalars(stmt, execution_options={"populate_existing": True})
            ).all()
        return Result.ok(tuple(meter_event_to_domain(row) for row in rows))

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        wf_id = escalation_workflow_id.strip()
        if not wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow_id that claimed these meter events.",
                )
            )
        err = validate_aware_utc(escalated_at_utc, field_name="escalated_at_utc")
        if err is not None:
            return Result.fail(err)
        clean_ids = sorted({eid.strip() for eid in event_ids if eid and eid.strip()})
        if not clean_ids:
            return Result.ok(0)

        esc_norm = escalated_at_utc.astimezone(UTC)
        total_updated = 0
        async with self._session.begin_nested(), intercept_db_errors():
            for idx in range(0, len(clean_ids), _ID_LIST_CHUNK_SIZE):
                chunk = clean_ids[idx : idx + _ID_LIST_CHUNK_SIZE]
                stmt = (
                    update(MeterEventRecord)
                    .where(
                        MeterEventRecord.id.in_(chunk),
                        MeterEventRecord.status == MeterEventStatus.ESCALATING.value,
                        MeterEventRecord.escalation_group_workflow_id == wf_id,
                    )
                    .values(
                        status=MeterEventStatus.ESCALATED.value,
                        escalation_lease_expires_at_utc=None,
                        escalated_at_utc=func.greatest(MeterEventRecord.detected_at_utc, esc_norm),
                    )
                    .returning(MeterEventRecord.id)
                )
                updated_ids = (await self._session.scalars(stmt)).all()
                total_updated += len(updated_ids)
        return Result.ok(total_updated)

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        wf_id = escalation_workflow_id.strip()
        if not wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow_id whose escalation lease should be released.",
                )
            )
        clean_ids = sorted({eid.strip() for eid in event_ids if eid and eid.strip()})
        if not clean_ids:
            return Result.ok(0)

        total_released = 0
        async with self._session.begin_nested(), intercept_db_errors():
            for idx in range(0, len(clean_ids), _ID_LIST_CHUNK_SIZE):
                chunk = clean_ids[idx : idx + _ID_LIST_CHUNK_SIZE]
                stmt = (
                    update(MeterEventRecord)
                    .where(
                        MeterEventRecord.id.in_(chunk),
                        MeterEventRecord.status == MeterEventStatus.ESCALATING.value,
                        MeterEventRecord.escalation_group_workflow_id == wf_id,
                    )
                    .values(
                        status=MeterEventStatus.OPEN.value,
                        escalation_group_workflow_id=None,
                        escalation_lease_expires_at_utc=None,
                    )
                    .returning(MeterEventRecord.id)
                )
                released_ids = (await self._session.scalars(stmt)).all()
                total_released += len(released_ids)
        return Result.ok(total_released)

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]:
        ext_id = external_event_id.strip()
        if not ext_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_EXTERNAL_EVENT_ID",
                    message="external_event_id must be non-empty.",
                    remediation_hint="Provide a non-blank external_event_id to mark resolved.",
                )
            )
        err = validate_aware_utc(resolved_at_utc, field_name="resolved_at_utc")
        if err is not None:
            return Result.fail(err)

        resolved_norm = resolved_at_utc.astimezone(UTC)
        stmt = (
            select(MeterEventRecord)
            .where(MeterEventRecord.external_event_id == ext_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            existing = (await self._session.execute(stmt)).scalar_one_or_none()
            if existing is None:
                return Result.fail(
                    NotFoundError(
                        code="METER_EVENT_NOT_FOUND",
                        message=f"MeterEvent '{ext_id}' does not exist.",
                        remediation_hint="Ensure the meter event was ingested before marking resolved.",
                    )
                )
            if existing.status == MeterEventStatus.RESOLVED.value:
                # Preserve original resolution timestamp for IEEE 1366 SAIDI/CAIDI integrity.
                return Result.ok(meter_event_to_domain(existing))
            if resolved_norm < existing.detected_at_utc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_RESOLVE_TIMESTAMP",
                        message="resolved_at_utc cannot precede detected_at_utc.",
                        remediation_hint="Verify HES clock synchronization before resolving event.",
                    )
                )
            existing.status = MeterEventStatus.RESOLVED.value
            existing.escalation_lease_expires_at_utc = None
            if existing.escalated_at_utc is None:
                existing.escalation_group_workflow_id = None
            existing.resolved_at_utc = resolved_norm
            await self._session.flush()
            return Result.ok(meter_event_to_domain(existing))

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]:
        cleaned = list(dict.fromkeys(s.strip() for s in meter_serials if s.strip()))
        if not cleaned:
            return frozenset()
        active_statuses = (
            MeterEventStatus.OPEN.value,
            MeterEventStatus.ESCALATING.value,
            MeterEventStatus.ESCALATED.value,
        )
        found: set[str] = set()
        for start in range(0, len(cleaned), _ID_LIST_CHUNK_SIZE):
            chunk = cleaned[start : start + _ID_LIST_CHUNK_SIZE]
            stmt = select(MeterEventRecord.meter_serial).where(
                MeterEventRecord.meter_serial.in_(chunk),
                MeterEventRecord.status.in_(active_statuses),
            )
            if event_category is not None:
                stmt = stmt.where(MeterEventRecord.event_category == event_category.value)
            stmt = stmt.distinct()
            rows = (await self._session.scalars(stmt)).all()
            found.update(rows)
        return frozenset(found)
