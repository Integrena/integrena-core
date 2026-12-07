"""Chunked trace retention cleanup use case(single-tenant)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import delete, select

from integrena_runtime.db.models import TraceEventRecord
from integrena_runtime.db.provider import DatabaseProvider
from integrena_runtime.strace.ports import TraceRetentionRepositoryPort

logger = structlog.get_logger(__name__)


@dataclass(frozen=True, kw_only=True)
class CleanTraceRetentionCommand:
    """Command parameters for pruning expired trace_events in bounded chunks."""

    trace_retention_days: int = 90


@dataclass(frozen=True, kw_only=True)
class CleanTraceRetentionResultDTO:
    """Summary count of deleted trace events."""

    trace_events_deleted: int


class SqlAlchemyTraceRetentionRepository(TraceRetentionRepositoryPort):
    """Chunked LIMIT-based retention cleaner owning dedicated per-job sessions."""

    _BATCH_SIZE: int = 1000

    def __init__(self, db_provider: DatabaseProvider, *, batch_size: int = 1000) -> None:
        self._db_provider = db_provider
        self._batch_size = batch_size

    async def cleanup_trace_events(self, retention_days: int) -> int:
        if retention_days < 0:
            raise ValueError("retention_days cannot be negative")
        cutoff = datetime.now(UTC) - timedelta(days=retention_days)
        deleted_total = 0
        async with self._db_provider.session() as session:
            while True:
                subq = (
                    select(TraceEventRecord.id)
                    .where(TraceEventRecord.created_at_utc < cutoff)
                    .limit(self._batch_size)
                )
                stmt = (
                    delete(TraceEventRecord)
                    .where(TraceEventRecord.id.in_(subq))
                    .returning(TraceEventRecord.id)
                )
                res = await session.execute(stmt)
                deleted = len(res.scalars().all())
                deleted_total += deleted
                await session.commit()
                if deleted < self._batch_size:
                    break
                await asyncio.sleep(0.1)
        return deleted_total


class CleanTraceRetentionUseCase:
    """Prunes expired trace_events in bounded chunks."""

    def __init__(self, repository: TraceRetentionRepositoryPort) -> None:
        self._repository = repository

    async def execute(
        self, command: CleanTraceRetentionCommand | None = None
    ) -> CleanTraceRetentionResultDTO:
        cmd = command or CleanTraceRetentionCommand()
        if cmd.trace_retention_days < 0:
            raise ValueError("retention_days cannot be negative")

        logger.info(
            "trace_retention_cleanup_started", trace_retention_days=cmd.trace_retention_days
        )
        deleted = await self._repository.cleanup_trace_events(
            retention_days=cmd.trace_retention_days,
        )
        logger.info("trace_retention_cleanup_completed", trace_events_deleted=deleted)
        return CleanTraceRetentionResultDTO(trace_events_deleted=deleted)
