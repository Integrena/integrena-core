"""Explicit SQLAlchemy Data Mapper repository for idempotent replay_ledger persistence."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from integrena_canonical import DomainError, Result
from integrena_runtime.db.exceptions import DuplicateEntityError
from integrena_runtime.db.interceptors import intercept_db_errors
from integrena_runtime.db.models import ReplayLedgerRecord
from integrena_runtime.replay.domain.dtos import ReplayAuditRecord
from integrena_runtime.replay.domain.enums import ReplayStage, ReplayStatus, ReplayTargetType
from integrena_runtime.replay.ports import ReplayLedgerRepositoryPort


def replay_ledger_to_domain(record: ReplayLedgerRecord) -> ReplayAuditRecord:
    """Explicit dot-notation mapper from ReplayLedgerRecord to ReplayAuditRecord."""
    return ReplayAuditRecord(
        id=record.id,
        idempotency_key=record.idempotency_key,
        target_type=ReplayTargetType(record.target_type),
        target_id=record.target_id,
        target_stage=ReplayStage(record.target_stage),
        trace_id=record.trace_id,
        parent_trace_id=record.parent_trace_id,
        original_trace_id=record.original_trace_id,
        correlation_id=record.correlation_id,
        actor=record.actor,
        reason=record.reason,
        payload_sha256=record.payload_sha256,
        payload_override=dict(record.payload_override)
        if record.payload_override is not None
        else None,
        affected_records=record.affected_records,
        status=ReplayStatus(record.status),
        error_message=record.error_message,
        created_at=record.created_at_utc,
        completed_at=record.completed_at_utc,
    )


def replay_ledger_to_record(audit: ReplayAuditRecord) -> ReplayLedgerRecord:
    """Explicit dot-notation mapper from ReplayAuditRecord to ReplayLedgerRecord."""
    return ReplayLedgerRecord(
        id=audit.id,
        idempotency_key=audit.idempotency_key,
        target_type=audit.target_type.value,
        target_id=audit.target_id,
        target_stage=audit.target_stage.value,
        trace_id=audit.trace_id,
        parent_trace_id=audit.parent_trace_id,
        original_trace_id=audit.original_trace_id,
        correlation_id=audit.correlation_id,
        actor=audit.actor,
        reason=audit.reason,
        payload_sha256=audit.payload_sha256,
        payload_override=dict(audit.payload_override)
        if audit.payload_override is not None
        else None,
        affected_records=audit.affected_records,
        status=audit.status.value,
        error_message=audit.error_message,
        created_at_utc=audit.created_at,
        completed_at_utc=audit.completed_at,
    )


class SqlAlchemyReplayLedgerRepository(ReplayLedgerRepositoryPort):
    """PostgreSQL repository enforcing unique idempotency keys and audit reason persistence."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None:
        stmt = select(ReplayLedgerRecord).where(
            ReplayLedgerRecord.idempotency_key == idempotency_key
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else replay_ledger_to_domain(record)

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                self._session.add(replay_ledger_to_record(record))
                await self._session.flush()
        except DuplicateEntityError:
            return Result.fail(
                DomainError(
                    code="DUPLICATE_REPLAY_IDEMPOTENCY_KEY",
                    message=f"Replay idempotency key '{record.idempotency_key}' already exists.",
                    remediation_hint="Read the existing replay ledger record to resolve idempotently.",
                )
            )
        return Result.ok(True)

    async def mark_status(
        self,
        replay_id: str,
        *,
        status: ReplayStatus,
        error_message: str | None = None,
    ) -> None:
        existing = await self._session.get(ReplayLedgerRecord, replay_id)
        if existing is None:
            return
        existing.status = status.value
        existing.error_message = error_message
        if status in (ReplayStatus.COMPLETED, ReplayStatus.FAILED):
            existing.completed_at_utc = datetime.now(UTC)
        await self._session.flush()
