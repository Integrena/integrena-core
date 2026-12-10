"""Explicit SQLAlchemy Data Mapper repository for immutable operator audit logs."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import ColumnElement, desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import AuditLogRepositoryPort, OperatorAuditEntry
from database.exceptions import DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy_store.models import AuditLogRecord
from energy_store.repositories._validation import validate_aware_utc
from seedwork import ConflictError, DomainError, Result


def _validate_pagination(limit: int, offset: int) -> tuple[int, int]:
    if isinstance(limit, bool) or limit <= 0 or limit > 500:
        raise ValueError("limit must be an int between 1 and 500")
    if isinstance(offset, bool) or offset < 0:
        raise ValueError("offset must be a non-negative int")
    return (limit, offset)


def _require_aware_utc(ts: datetime | None, *, field_name: str) -> datetime | None:
    if ts is None:
        return None
    err = validate_aware_utc(ts, field_name=field_name)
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
    safe_from = _require_aware_utc(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc(to_utc, field_name="to_utc")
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
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_AUDIT_LOG_ID",
                    message=f"Audit log entry '{entry.id}' already exists.",
                    remediation_hint="Generate a fresh audit log ID via IdPrefix.AUDIT_LOG.",
                )
            )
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
