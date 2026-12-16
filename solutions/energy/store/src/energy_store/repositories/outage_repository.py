"""Explicit SQLAlchemy Data Mapper repository for Grid Outages and two-phase lease escalation."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import Update, and_, case, func, or_, select, update
from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy_canonical import (
    OutageRecord,
    OutageRepositoryPort,
    OutageSeverity,
    OutageStatus,
)
from energy_store.models import OutageRecordOrm
from energy_store.repositories._validation import validate_aware_utc
from seedwork import ConflictError, DomainError, NotFoundError, Result, ValidationError

_MAX_SWEEP_LIMIT = 2000
_UPSERT_CHUNK_SIZE = 1000
_ID_LIST_CHUNK_SIZE = 5000

_SEVERITY_RANK: dict[OutageSeverity, int] = {
    OutageSeverity.SINGLE_METER: 1,
    OutageSeverity.TRANSFORMER: 2,
    OutageSeverity.FEEDER: 3,
}


def _strip_optional(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def outage_to_domain(record: OutageRecordOrm) -> OutageRecord:
    return OutageRecord(
        id=record.id,
        external_outage_id=record.external_outage_id,
        meter_serial=record.meter_serial,
        hes_vendor=record.hes_vendor,
        severity=OutageSeverity(record.severity),
        status=OutageStatus(record.status),
        detected_at_utc=record.detected_at_utc,
        service_point_id=record.service_point_id,
        transformer_id=record.transformer_id,
        feeder_id=record.feeder_id,
        escalation_group_workflow_id=record.escalation_group_workflow_id,
        escalation_lease_expires_at_utc=record.escalation_lease_expires_at_utc,
        escalated_at_utc=record.escalated_at_utc,
        restored_at_utc=record.restored_at_utc,
    )


def outage_to_record(outage: OutageRecord) -> OutageRecordOrm:
    return OutageRecordOrm(
        id=outage.id.strip(),
        external_outage_id=outage.external_outage_id.strip(),
        meter_serial=outage.meter_serial.strip(),
        service_point_id=_strip_optional(outage.service_point_id),
        transformer_id=_strip_optional(outage.transformer_id),
        feeder_id=_strip_optional(outage.feeder_id),
        hes_vendor=outage.hes_vendor.strip().lower(),
        severity=outage.severity.value,
        status=outage.status.value,
        escalation_group_workflow_id=_strip_optional(outage.escalation_group_workflow_id),
        escalation_lease_expires_at_utc=(
            outage.escalation_lease_expires_at_utc.astimezone(UTC)
            if outage.escalation_lease_expires_at_utc is not None
            else None
        ),
        detected_at_utc=outage.detected_at_utc.astimezone(UTC),
        escalated_at_utc=(
            outage.escalated_at_utc.astimezone(UTC) if outage.escalated_at_utc is not None else None
        ),
        restored_at_utc=(
            outage.restored_at_utc.astimezone(UTC) if outage.restored_at_utc is not None else None
        ),
    )


def deduplicate_outage_batch(records: Sequence[OutageRecord]) -> list[OutageRecord]:
    """Merge duplicate external_outage_id rows in-memory to prevent PG SQLSTATE 21000 crashes.

    Preserves highest severity (FEEDER > TRANSFORMER > SINGLE_METER), coalesces non-null
    topology fields, and retains the earliest detected_at_utc.
    """
    merged: dict[str, OutageRecord] = {}
    for rec in records:
        key = rec.external_outage_id.strip()
        existing = merged.get(key)
        if existing is None:
            merged[key] = OutageRecord(
                id=rec.id.strip(),
                external_outage_id=key,
                meter_serial=rec.meter_serial.strip(),
                hes_vendor=rec.hes_vendor.strip().lower(),
                severity=rec.severity,
                status=rec.status,
                detected_at_utc=rec.detected_at_utc.astimezone(UTC),
                service_point_id=_strip_optional(rec.service_point_id),
                transformer_id=_strip_optional(rec.transformer_id),
                feeder_id=_strip_optional(rec.feeder_id),
                escalation_group_workflow_id=_strip_optional(rec.escalation_group_workflow_id),
                escalation_lease_expires_at_utc=(
                    rec.escalation_lease_expires_at_utc.astimezone(UTC)
                    if rec.escalation_lease_expires_at_utc is not None
                    else None
                ),
                escalated_at_utc=(
                    rec.escalated_at_utc.astimezone(UTC)
                    if rec.escalated_at_utc is not None
                    else None
                ),
                restored_at_utc=(
                    rec.restored_at_utc.astimezone(UTC) if rec.restored_at_utc is not None else None
                ),
            )
            continue

        higher_sev = (
            existing.severity
            if existing.status is OutageStatus.RESTORED
            else (
                rec.severity
                if _SEVERITY_RANK[rec.severity] > _SEVERITY_RANK[existing.severity]
                else existing.severity
            )
        )
        earliest_ts = (
            existing.detected_at_utc
            if existing.status is OutageStatus.RESTORED
            else min(existing.detected_at_utc, rec.detected_at_utc.astimezone(UTC))
        )
        merged[key] = OutageRecord(
            id=existing.id,
            external_outage_id=key,
            meter_serial=existing.meter_serial,
            hes_vendor=existing.hes_vendor,
            severity=higher_sev,
            status=existing.status,
            detected_at_utc=earliest_ts,
            service_point_id=_strip_optional(rec.service_point_id) or existing.service_point_id,
            transformer_id=_strip_optional(rec.transformer_id) or existing.transformer_id,
            feeder_id=_strip_optional(rec.feeder_id) or existing.feeder_id,
            escalation_group_workflow_id=existing.escalation_group_workflow_id,
            escalation_lease_expires_at_utc=existing.escalation_lease_expires_at_utc,
            escalated_at_utc=existing.escalated_at_utc,
            restored_at_utc=existing.restored_at_utc,
        )
    return list(merged.values())


def _validate_outage_record(rec: OutageRecord) -> DomainError | None:
    if (
        not rec.id.strip()
        or not rec.external_outage_id.strip()
        or not rec.meter_serial.strip()
        or not rec.hes_vendor.strip()
    ):
        return ValidationError(
            code="INVALID_OUTAGE_RECORD",
            message="Outage id, external_outage_id, meter_serial, and hes_vendor must be non-empty.",
            remediation_hint="Provide non-blank identifiers before persisting OutageRecord.",
        )
    for name, ts in (
        ("detected_at_utc", rec.detected_at_utc),
        ("escalation_lease_expires_at_utc", rec.escalation_lease_expires_at_utc),
        ("escalated_at_utc", rec.escalated_at_utc),
        ("restored_at_utc", rec.restored_at_utc),
    ):
        if ts is not None:
            err = validate_aware_utc(ts, field_name=name)
            if err is not None:
                return err
    wf_present = bool(_strip_optional(rec.escalation_group_workflow_id))
    if rec.status is OutageStatus.ESCALATING:
        if not wf_present or rec.escalation_lease_expires_at_utc is None:
            return ValidationError(
                code="INVALID_OUTAGE_STATE",
                message="ESCALATING outage requires escalation_group_workflow_id and escalation_lease_expires_at_utc.",
                remediation_hint="Claim outages via claim_overdue_open_outages() to set lease fields.",
            )
        if rec.escalated_at_utc is not None:
            return ValidationError(
                code="INVALID_OUTAGE_STATE",
                message="ESCALATING outage must not set escalated_at_utc.",
                remediation_hint="Set escalated_at_utc only when transitioning to ESCALATED.",
            )
    else:
        if rec.escalation_lease_expires_at_utc is not None:
            return ValidationError(
                code="INVALID_OUTAGE_STATE",
                message=f"Outage in status '{rec.status.value}' must not set escalation_lease_expires_at_utc.",
                remediation_hint="Clear escalation_lease_expires_at_utc when not ESCALATING.",
            )
    if rec.status is OutageStatus.OPEN and (wf_present or rec.escalated_at_utc is not None):
        return ValidationError(
            code="INVALID_OUTAGE_STATE",
            message="OPEN outage must not set escalation_group_workflow_id or escalated_at_utc.",
            remediation_hint="Clear escalation metadata on OPEN outage records.",
        )
    if rec.status is OutageStatus.ESCALATED and (not wf_present or rec.escalated_at_utc is None):
        return ValidationError(
            code="INVALID_OUTAGE_STATE",
            message="ESCALATED outage requires escalation_group_workflow_id and escalated_at_utc.",
            remediation_hint="Confirm escalations via confirm_escalated().",
        )
    if rec.status is OutageStatus.RESTORED:
        if rec.restored_at_utc is None:
            return ValidationError(
                code="INVALID_OUTAGE_STATE",
                message="RESTORED outage requires restored_at_utc.",
                remediation_hint="Provide restored_at_utc when persisting a RESTORED outage.",
            )
        if rec.restored_at_utc.astimezone(UTC) < rec.detected_at_utc.astimezone(UTC):
            return ValidationError(
                code="INVALID_RESTORE_TIMESTAMP",
                message="restored_at_utc cannot precede detected_at_utc.",
                remediation_hint="Verify HES clock synchronization before persisting restored outage.",
            )
    elif rec.restored_at_utc is not None:
        return ValidationError(
            code="INVALID_OUTAGE_STATE",
            message=f"Outage in status '{rec.status.value}' must not set restored_at_utc.",
            remediation_hint="Use mark_restored() to transition an outage to RESTORED.",
        )
    return None


def build_outage_bulk_upsert_stmt(records: Sequence[OutageRecord]) -> PgInsert:
    """Single round-trip PostgreSQL INSERT ... ON CONFLICT DO UPDATE with COALESCE & monotonic severity."""
    deduped = deduplicate_outage_batch(records)
    rows = [
        {
            "id": rec.id,
            "external_outage_id": rec.external_outage_id,
            "meter_serial": rec.meter_serial,
            "service_point_id": rec.service_point_id,
            "transformer_id": rec.transformer_id,
            "feeder_id": rec.feeder_id,
            "hes_vendor": rec.hes_vendor,
            "severity": rec.severity.value,
            "status": rec.status.value,
            "escalation_group_workflow_id": rec.escalation_group_workflow_id,
            "escalation_lease_expires_at_utc": rec.escalation_lease_expires_at_utc,
            "detected_at_utc": rec.detected_at_utc,
            "escalated_at_utc": rec.escalated_at_utc,
            "restored_at_utc": rec.restored_at_utc,
        }
        for rec in deduped
    ]
    base = pg_insert(OutageRecordOrm).values(rows)
    incoming_rank = case(
        (base.excluded.severity == OutageSeverity.FEEDER.value, 3),
        (base.excluded.severity == OutageSeverity.TRANSFORMER.value, 2),
        else_=1,
    )
    existing_rank = case(
        (OutageRecordOrm.severity == OutageSeverity.FEEDER.value, 3),
        (OutageRecordOrm.severity == OutageSeverity.TRANSFORMER.value, 2),
        else_=1,
    )
    monotonic_severity = case(
        (OutageRecordOrm.status == OutageStatus.RESTORED.value, OutageRecordOrm.severity),
        (incoming_rank > existing_rank, base.excluded.severity),
        else_=OutageRecordOrm.severity,
    )
    return base.on_conflict_do_update(
        index_elements=["external_outage_id"],
        set_={
            "service_point_id": func.coalesce(
                base.excluded.service_point_id, OutageRecordOrm.service_point_id
            ),
            "transformer_id": func.coalesce(
                base.excluded.transformer_id, OutageRecordOrm.transformer_id
            ),
            "feeder_id": func.coalesce(base.excluded.feeder_id, OutageRecordOrm.feeder_id),
            "severity": monotonic_severity,
            "detected_at_utc": case(
                (
                    OutageRecordOrm.status == OutageStatus.RESTORED.value,
                    OutageRecordOrm.detected_at_utc,
                ),
                else_=func.least(OutageRecordOrm.detected_at_utc, base.excluded.detected_at_utc),
            ),
        },
    )


def build_claim_overdue_outages_stmt(
    *,
    older_than_utc: datetime,
    escalation_workflow_id: str,
    now_utc: datetime,
    lease_expires_at_utc: datetime,
    limit: int,
) -> Update:
    """Single atomic PostgreSQL CTE claiming OPEN or lease-expired ESCALATING outages via SKIP LOCKED."""
    if isinstance(limit, bool) or limit <= 0 or limit > _MAX_SWEEP_LIMIT:
        raise ValueError(f"limit must be an int between 1 and {_MAX_SWEEP_LIMIT}")
    cutoff = older_than_utc.astimezone(UTC)
    now_norm = now_utc.astimezone(UTC)
    lease_norm = lease_expires_at_utc.astimezone(UTC)

    candidate_ids = (
        select(OutageRecordOrm.id)
        .where(
            OutageRecordOrm.status.in_((OutageStatus.OPEN.value, OutageStatus.ESCALATING.value)),
            OutageRecordOrm.detected_at_utc <= cutoff,
            or_(
                OutageRecordOrm.status == OutageStatus.OPEN.value,
                and_(
                    OutageRecordOrm.status == OutageStatus.ESCALATING.value,
                    OutageRecordOrm.escalation_lease_expires_at_utc <= now_norm,
                ),
            ),
        )
        .order_by(OutageRecordOrm.detected_at_utc.asc(), OutageRecordOrm.id.asc())
        .limit(limit)
        .with_for_update(skip_locked=True)
        .cte("overdue_outage_candidates")
    )
    return (
        update(OutageRecordOrm)
        .where(OutageRecordOrm.id == candidate_ids.c.id)
        .values(
            status=OutageStatus.ESCALATING.value,
            escalation_group_workflow_id=escalation_workflow_id.strip(),
            escalation_lease_expires_at_utc=lease_norm,
        )
        .returning(OutageRecordOrm)
    )


class SqlAlchemyOutageRepository(OutageRepositoryPort):
    """PostgreSQL repository for outage micro-batch upserts and two-phase lease sweeps."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_external_id(self, external_outage_id: str) -> OutageRecord | None:
        cleaned = external_outage_id.strip()
        if not cleaned:
            return None
        stmt = select(OutageRecordOrm).where(OutageRecordOrm.external_outage_id == cleaned)
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else outage_to_domain(row)

    async def bulk_upsert(
        self, records: Sequence[OutageRecord]
    ) -> Result[tuple[OutageRecord, ...], DomainError]:
        if not records:
            return Result.ok(())
        for rec in records:
            err = _validate_outage_record(rec)
            if err is not None:
                return Result.fail(err)

        deduped = deduplicate_outage_batch(records)
        persisted_all: list[OutageRecord] = []
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                for idx in range(0, len(deduped), _UPSERT_CHUNK_SIZE):
                    chunk = deduped[idx : idx + _UPSERT_CHUNK_SIZE]
                    stmt = build_outage_bulk_upsert_stmt(chunk).returning(OutageRecordOrm)
                    persisted = (
                        await self._session.scalars(
                            stmt, execution_options={"populate_existing": True}
                        )
                    ).all()
                    persisted_all.extend(outage_to_domain(row) for row in persisted)
        except DuplicateEntityError as exc:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_OUTAGE_ID",
                    message=f"Outage bulk upsert conflicted on unique key ({exc.constraint_name}).",
                    remediation_hint="Ensure distinct external_outage_id records carry unique primary IDs.",
                )
            )
        return Result.ok(tuple(persisted_all))

    async def claim_overdue_open_outages(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        limit: int = 500,
    ) -> Result[tuple[OutageRecord, ...], DomainError]:
        wf_id = escalation_workflow_id.strip()
        if not wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow_id claiming overdue outages.",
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

        stmt = build_claim_overdue_outages_stmt(
            older_than_utc=older_than_utc,
            escalation_workflow_id=wf_id,
            now_utc=now_utc,
            lease_expires_at_utc=lease_expires_at_utc,
            limit=limit,
        )
        async with self._session.begin_nested(), intercept_db_errors():
            rows = (
                await self._session.scalars(stmt, execution_options={"populate_existing": True})
            ).all()
        return Result.ok(tuple(outage_to_domain(row) for row in rows))

    async def confirm_escalated(
        self,
        *,
        outage_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        wf_id = escalation_workflow_id.strip()
        if not wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow_id that claimed these outages.",
                )
            )
        err = validate_aware_utc(escalated_at_utc, field_name="escalated_at_utc")
        if err is not None:
            return Result.fail(err)
        clean_ids = sorted({oid.strip() for oid in outage_ids if oid and oid.strip()})
        if not clean_ids:
            return Result.ok(0)

        total_updated = 0
        async with self._session.begin_nested(), intercept_db_errors():
            for idx in range(0, len(clean_ids), _ID_LIST_CHUNK_SIZE):
                chunk = clean_ids[idx : idx + _ID_LIST_CHUNK_SIZE]
                stmt = (
                    update(OutageRecordOrm)
                    .where(
                        OutageRecordOrm.id.in_(chunk),
                        OutageRecordOrm.status == OutageStatus.ESCALATING.value,
                        OutageRecordOrm.escalation_group_workflow_id == wf_id,
                    )
                    .values(
                        status=OutageStatus.ESCALATED.value,
                        escalation_lease_expires_at_utc=None,
                        escalated_at_utc=escalated_at_utc.astimezone(UTC),
                    )
                    .returning(OutageRecordOrm.id)
                )
                updated_ids = (await self._session.scalars(stmt)).all()
                total_updated += len(updated_ids)
        return Result.ok(total_updated)

    async def release_escalation_claim(
        self,
        *,
        outage_ids: Sequence[str],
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
        clean_ids = sorted({oid.strip() for oid in outage_ids if oid and oid.strip()})
        if not clean_ids:
            return Result.ok(0)

        total_released = 0
        async with self._session.begin_nested(), intercept_db_errors():
            for idx in range(0, len(clean_ids), _ID_LIST_CHUNK_SIZE):
                chunk = clean_ids[idx : idx + _ID_LIST_CHUNK_SIZE]
                stmt = (
                    update(OutageRecordOrm)
                    .where(
                        OutageRecordOrm.id.in_(chunk),
                        OutageRecordOrm.status == OutageStatus.ESCALATING.value,
                        OutageRecordOrm.escalation_group_workflow_id == wf_id,
                    )
                    .values(
                        status=OutageStatus.OPEN.value,
                        escalation_group_workflow_id=None,
                        escalation_lease_expires_at_utc=None,
                    )
                    .returning(OutageRecordOrm.id)
                )
                released_ids = (await self._session.scalars(stmt)).all()
                total_released += len(released_ids)
        return Result.ok(total_released)

    async def mark_restored(
        self,
        *,
        external_outage_id: str,
        restored_at_utc: datetime,
    ) -> Result[OutageRecord, DomainError]:
        ext_id = external_outage_id.strip()
        if not ext_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_EXTERNAL_OUTAGE_ID",
                    message="external_outage_id must be non-empty.",
                    remediation_hint="Provide a non-blank external_outage_id to mark restored.",
                )
            )
        err = validate_aware_utc(restored_at_utc, field_name="restored_at_utc")
        if err is not None:
            return Result.fail(err)

        restored_norm = restored_at_utc.astimezone(UTC)
        stmt = (
            select(OutageRecordOrm)
            .where(OutageRecordOrm.external_outage_id == ext_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            existing = (await self._session.execute(stmt)).scalar_one_or_none()
            if existing is None:
                return Result.fail(
                    NotFoundError(
                        code="OUTAGE_NOT_FOUND",
                        message=f"Outage '{ext_id}' does not exist.",
                        remediation_hint="Ensure the outage event was ingested before marking restored.",
                    )
                )
            if existing.status == OutageStatus.RESTORED.value:
                # Preserve original restoration timestamp for IEEE 1366 SAIDI/CAIDI integrity.
                return Result.ok(outage_to_domain(existing))
            if restored_norm < existing.detected_at_utc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_RESTORE_TIMESTAMP",
                        message="restored_at_utc cannot precede detected_at_utc.",
                        remediation_hint="Verify HES clock synchronization before restoring outage.",
                    )
                )
            existing.status = OutageStatus.RESTORED.value
            existing.escalation_lease_expires_at_utc = None
            if existing.escalated_at_utc is None:
                existing.escalation_group_workflow_id = None
            existing.restored_at_utc = restored_norm
            await self._session.flush()
            return Result.ok(outage_to_domain(existing))

    async def list_open_outage_meter_serials(
        self,
        meter_serials: Sequence[str],
    ) -> frozenset[str]:
        cleaned = list(dict.fromkeys(s.strip() for s in meter_serials if s.strip()))
        if not cleaned:
            return frozenset()
        active_statuses = (
            OutageStatus.OPEN.value,
            OutageStatus.ESCALATING.value,
            OutageStatus.ESCALATED.value,
        )
        found: set[str] = set()
        for start in range(0, len(cleaned), _ID_LIST_CHUNK_SIZE):
            chunk = cleaned[start : start + _ID_LIST_CHUNK_SIZE]
            stmt = (
                select(OutageRecordOrm.meter_serial)
                .where(
                    OutageRecordOrm.meter_serial.in_(chunk),
                    OutageRecordOrm.status.in_(active_statuses),
                )
                .distinct()
            )
            rows = (await self._session.scalars(stmt)).all()
            found.update(rows)
        return frozenset(found)
