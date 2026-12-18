"""Explicit SQLAlchemy Data Mapper repositories for audit_log and raw_event_audit."""

from __future__ import annotations

from datetime import datetime

import structlog
from sqlalchemy import ColumnElement, Select, desc, func, select
from sqlalchemy.exc import DataError, IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from audit.domain import (
    ALLOWED_RAW_EVENT_TRANSITIONS,
    OperatorAuditEntry,
    RawEventAudit,
    RawEventStatus,
)
from audit.models import AuditLogRecord, RawEventAuditRecord
from audit.ports import (
    AuditLogRepositoryPort,
    RawEventAuditQueryPort,
    RawEventAuditRepositoryPort,
)
from database import SessionProviderPort, run_db_read, run_db_write_result
from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import (
    PostgresErrorCodes,
    extract_postgres_error_metadata,
    intercept_db_errors,
)
from seedwork import (
    ConflictError,
    DomainError,
    Result,
    TransientError,
    ValidationError,
    require_aware_utc,
)

logger = structlog.get_logger(__name__)


def _audit_persist_error_from_exception(entry: OperatorAuditEntry, exc: Exception) -> DomainError:
    if isinstance(exc, DuplicateEntityError):
        return ConflictError(
            code="DUPLICATE_AUDIT_LOG_ID",
            message=f"Audit log entry '{entry.id}' already exists.",
            remediation_hint="Generate a fresh audit log ID via AuditIdPrefix.AUDIT_LOG.",
        )
    if isinstance(exc, IntegrityError):
        sqlstate, _ = extract_postgres_error_metadata(exc)
        if sqlstate == PostgresErrorCodes.UNIQUE_VIOLATION.value:
            return ConflictError(
                code="DUPLICATE_AUDIT_LOG_ID",
                message=f"Audit log entry '{entry.id}' already exists.",
                remediation_hint="Generate a fresh audit log ID via AuditIdPrefix.AUDIT_LOG.",
            )
    if isinstance(exc, DatabaseError | DataError | IntegrityError):
        logger.exception(
            "audit_log_constraint_violation",
            audit_id=entry.id,
            action=entry.action,
            resource_type=entry.resource_type,
            resource_id=entry.resource_id,
        )
        return ValidationError(
            code="AUDIT_LOG_CONSTRAINT_VIOLATION",
            message=f"Operator audit record '{entry.id}' violated database constraints.",
            remediation_hint="Verify audit_log field lengths and schema constraints.",
        )
    logger.exception(
        "audit_log_persist_transient_failure",
        audit_id=entry.id,
        action=entry.action,
        resource_type=entry.resource_type,
        resource_id=entry.resource_id,
    )
    return TransientError(
        code="AUDIT_LOG_PERSIST_FAILED",
        message="Failed to persist immutable operator audit record.",
        remediation_hint="Verify PostgreSQL connectivity and retry the audited operation.",
    )


def _validate_pagination(limit: int, offset: int) -> tuple[int, int]:
    if isinstance(limit, bool) or limit <= 0 or limit > 500:
        raise ValueError("limit must be an int between 1 and 500")
    if isinstance(offset, bool) or offset < 0:
        raise ValueError("offset must be a non-negative int")
    return (limit, offset)


def _require_aware_utc_or_raise(ts: datetime | None, *, field_name: str) -> datetime | None:
    if ts is None:
        return None
    err = require_aware_utc(ts, field_name)
    if err is not None:
        raise ValueError(err.message)
    return ts


def audit_log_to_domain(record: AuditLogRecord) -> OperatorAuditEntry:
    """Explicit dot-notation mapper from ORM AuditLogRecord to pure OperatorAuditEntry."""
    return OperatorAuditEntry(
        id=record.id,
        actor_subject=record.actor_subject,
        action=record.action,
        resource_type=record.resource_type,
        resource_id=record.resource_id,
        reason=record.reason,
        metadata=dict(record.metadata_json),
        created_at_utc=record.created_at_utc,
    )


def audit_log_to_record(entry: OperatorAuditEntry) -> AuditLogRecord:
    """Explicit dot-notation mapper from pure OperatorAuditEntry to ORM AuditLogRecord."""
    return AuditLogRecord(
        id=entry.id,
        actor_subject=entry.actor_subject,
        action=entry.action,
        resource_type=entry.resource_type,
        resource_id=entry.resource_id,
        reason=entry.reason,
        metadata_json=dict(entry.metadata),
        created_at_utc=entry.created_at_utc,
    )


def raw_event_audit_to_domain(record: RawEventAuditRecord) -> RawEventAudit:
    return RawEventAudit(
        id=record.id,
        source_system=record.source_system,
        event_type=record.event_type,
        payload_sha256=record.payload_sha256,
        payload_bytes=record.payload_bytes,
        status=RawEventStatus(record.status),
        received_at_utc=record.received_at_utc,
        external_dedup_key=record.external_dedup_key,
        correlation_id=record.correlation_id,
        http_status_code=record.http_status_code,
        request_payload_json=(
            dict(record.request_payload_json) if record.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(record.response_payload_json) if record.response_payload_json is not None else None
        ),
        bronze_uri=record.bronze_uri,
        quarantine_reason_code=record.quarantine_reason_code,
        processed_at_utc=record.processed_at_utc,
    )


def raw_event_audit_to_record(event: RawEventAudit) -> RawEventAuditRecord:
    return RawEventAuditRecord(
        id=event.id,
        source_system=event.source_system,
        event_type=event.event_type,
        external_dedup_key=event.external_dedup_key,
        correlation_id=event.correlation_id,
        payload_sha256=event.payload_sha256,
        payload_bytes=event.payload_bytes,
        http_status_code=event.http_status_code,
        request_payload_json=(
            dict(event.request_payload_json) if event.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(event.response_payload_json) if event.response_payload_json is not None else None
        ),
        bronze_uri=event.bronze_uri,
        status=event.status.value,
        quarantine_reason_code=event.quarantine_reason_code,
        received_at_utc=event.received_at_utc,
        processed_at_utc=event.processed_at_utc,
    )


def build_raw_event_by_sha_stmt(payload_sha256: str) -> Select[RawEventAuditRecord]:
    return (
        select(RawEventAuditRecord)
        .where(RawEventAuditRecord.payload_sha256 == payload_sha256.strip().lower())
        .order_by(RawEventAuditRecord.received_at_utc.desc(), RawEventAuditRecord.id.desc())
        .limit(1)
    )


def build_raw_event_by_dedup_stmt(
    *, source_system: str, event_type: str, external_dedup_key: str
) -> Select[RawEventAuditRecord]:
    return select(RawEventAuditRecord).where(
        RawEventAuditRecord.source_system == source_system.strip(),
        RawEventAuditRecord.event_type == event_type.strip(),
        RawEventAuditRecord.external_dedup_key == external_dedup_key.strip(),
    )


def build_lock_raw_event_stmt(event_id: str) -> Select[RawEventAuditRecord]:
    return (
        select(RawEventAuditRecord)
        .where(RawEventAuditRecord.id == event_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_raw_event_update(
    existing: RawEventAuditRecord, event: RawEventAudit
) -> DomainError | None:
    if existing.payload_sha256 != event.payload_sha256:
        return ConflictError(
            code="RAW_EVENT_PAYLOAD_IMMUTABLE",
            message=(
                f"Cannot mutate payload_sha256 on RawEventAudit '{event.id}' "
                f"({existing.payload_sha256} != {event.payload_sha256})."
            ),
            remediation_hint="Inbound raw audit payloads are immutable once persisted.",
        )
    current_status = RawEventStatus(existing.status)
    if (
        event.status is not current_status
        and event.status not in ALLOWED_RAW_EVENT_TRANSITIONS[current_status]
    ):
        return ConflictError(
            code="INVALID_RAW_EVENT_TRANSITION",
            message=(
                f"Cannot transition persisted RawEventAudit '{event.id}' from "
                f"{current_status.value} to {event.status.value}."
            ),
            remediation_hint=(
                "NORMALIZED and REJECTED_UNMAPPED_ROUTE raw events are terminal and cannot regress."
            ),
        )
    return None


def apply_raw_event_update(existing: RawEventAuditRecord, event: RawEventAudit) -> None:
    existing.status = event.status.value
    existing.http_status_code = event.http_status_code
    existing.response_payload_json = (
        dict(event.response_payload_json) if event.response_payload_json is not None else None
    )
    existing.quarantine_reason_code = event.quarantine_reason_code
    existing.processed_at_utc = event.processed_at_utc


def duplicate_raw_event_error(event: RawEventAudit) -> DomainError:
    return ConflictError(
        code="DUPLICATE_RAW_EVENT",
        message=(
            f"Inbound event already exists for source='{event.source_system}', "
            f"event_type='{event.event_type}', dedup_key='{event.external_dedup_key}'."
        ),
        remediation_hint="Fetch existing RawEventAudit by external_dedup_key or id for idempotent replay.",
    )


def _build_audit_predicates(
    *,
    actor_subject: str | None = None,
    action: str | None = None,
    resource_type: str | None = None,
    resource_id: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if actor_subject and actor_subject.strip():
        predicates.append(AuditLogRecord.actor_subject == actor_subject.strip())
    if action and action.strip():
        predicates.append(AuditLogRecord.action == action.strip())
    if resource_type and resource_type.strip():
        predicates.append(AuditLogRecord.resource_type == resource_type.strip())
    if resource_id and resource_id.strip():
        predicates.append(AuditLogRecord.resource_id == resource_id.strip())
    safe_from = _require_aware_utc_or_raise(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc_or_raise(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(AuditLogRecord.created_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(AuditLogRecord.created_at_utc <= safe_to)
    return predicates


class SqlAlchemyAuditLogRepository(AuditLogRepositoryPort):
    """Append-only PostgreSQL audit trail repository."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def append(self, entry: OperatorAuditEntry) -> Result[OperatorAuditEntry, DomainError]:
        record = audit_log_to_record(entry)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                self._session.add(record)
                await self._session.flush()
        except (DatabaseError, SQLAlchemyError) as exc:
            return Result.fail(_audit_persist_error_from_exception(entry, exc))
        return Result.ok(audit_log_to_domain(record))

    async def list_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[OperatorAuditEntry, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_audit_predicates(
            actor_subject=actor_subject,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(AuditLogRecord)
            .where(*predicates)
            .order_by(desc(AuditLogRecord.created_at_utc), desc(AuditLogRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(audit_log_to_domain(row) for row in rows)

    async def count_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_audit_predicates(
            actor_subject=actor_subject,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(AuditLogRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())


class DatabaseProviderAuditLogRepository(AuditLogRepositoryPort):
    """Session-per-operation AuditLogRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def append(self, entry: OperatorAuditEntry) -> Result[OperatorAuditEntry, DomainError]:
        try:
            return await run_db_write_result(
                self._db, lambda s: SqlAlchemyAuditLogRepository(s).append(entry)
            )
        except (DatabaseError, SQLAlchemyError) as exc:
            return Result.fail(_audit_persist_error_from_exception(entry, exc))

    async def list_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[OperatorAuditEntry, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyAuditLogRepository(s).list_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            ),
        )

    async def count_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyAuditLogRepository(s).count_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
            ),
        )


class SqlAlchemyRawEventAuditRepository(RawEventAuditRepositoryPort, RawEventAuditQueryPort):
    """PostgreSQL repository for inbound transactional raw request/response audit records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        clean_id = event_id.strip()
        if not clean_id:
            return None
        record = await self._session.get(RawEventAuditRecord, clean_id)
        return None if record is None else raw_event_audit_to_domain(record)

    async def get_by_correlation_id(self, correlation_id: str) -> RawEventAudit | None:
        clean = correlation_id.strip()
        if not clean:
            return None
        stmt = (
            select(RawEventAuditRecord)
            .where(
                RawEventAuditRecord.correlation_id.is_not(None),
                RawEventAuditRecord.correlation_id == clean,
            )
            .order_by(desc(RawEventAuditRecord.received_at_utc), desc(RawEventAuditRecord.id))
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else raw_event_audit_to_domain(row)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        record = (
            await self._session.execute(build_raw_event_by_sha_stmt(payload_sha256))
        ).scalar_one_or_none()
        return None if record is None else raw_event_audit_to_domain(record)

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        stmt = build_raw_event_by_dedup_stmt(
            source_system=source_system,
            event_type=event_type,
            external_dedup_key=external_dedup_key,
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else raw_event_audit_to_domain(record)

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        clean_src = source_system.strip()
        clean_key = external_dedup_key.strip()
        if not clean_src or not clean_key:
            return None
        stmt = (
            select(RawEventAuditRecord)
            .where(
                RawEventAuditRecord.source_system == clean_src,
                RawEventAuditRecord.external_dedup_key == clean_key,
            )
            .order_by(desc(RawEventAuditRecord.received_at_utc), desc(RawEventAuditRecord.id))
            .limit(1)
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else raw_event_audit_to_domain(record)

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        existing = (
            await self._session.execute(build_lock_raw_event_stmt(event.id))
        ).scalar_one_or_none()
        if existing is None:
            record = raw_event_audit_to_record(event)
            try:
                async with self._session.begin_nested(), intercept_db_errors():
                    self._session.add(record)
                    await self._session.flush()
            except DuplicateEntityError:
                return Result.fail(duplicate_raw_event_error(event))
            return Result.ok(raw_event_audit_to_domain(record))

        err = validate_raw_event_update(existing, event)
        if err is not None:
            return Result.fail(err)

        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_raw_event_update(existing, event)
                await self._session.flush()
        except DatabaseError as exc:
            self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="RAW_EVENT_PERSISTENCE_FAILED",
                    message=f"Failed to update RawEventAudit '{event.id}': {exc}",
                    remediation_hint="Verify RawEventAudit fields satisfy schema constraints.",
                )
            )
        return Result.ok(raw_event_audit_to_domain(existing))


class DatabaseProviderRawEventRepository(RawEventAuditRepositoryPort, RawEventAuditQueryPort):
    """Session-per-operation RawEventAuditRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_id(event_id)
        )

    async def get_by_correlation_id(self, correlation_id: str) -> RawEventAudit | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_correlation_id(correlation_id),
        )

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_sha256(payload_sha256),
        )

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_dedup_key(
                source_system=source_system,
                event_type=event_type,
                external_dedup_key=external_dedup_key,
            ),
        )

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_source_and_dedup_key(
                source_system=source_system,
                external_dedup_key=external_dedup_key,
            ),
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyRawEventAuditRepository(s).save(event)
        )
