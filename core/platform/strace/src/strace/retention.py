"""Chunked trace retention cleanup use case with deterministic clock and SKIP LOCKED safety."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from sqlalchemy import delete, select

from database import SessionProviderPort
from strace.models import TraceEventRecord
from strace.ports import TraceRetentionRepositoryPort

logger = structlog.get_logger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, kw_only=True)
class CleanTraceRetentionCommand:
    """Command parameters for pruning expired trace_events in bounded chunks."""

    trace_retention_days: int = 90


@dataclass(frozen=True, kw_only=True)
class CleanTraceRetentionResultDTO:
    """Summary count of deleted trace events."""

    trace_events_deleted: int


class SqlAlchemyTraceRetentionRepository(TraceRetentionRepositoryPort):
    """Chunked LIMIT-based retention cleaner opening a fresh transaction per batch."""

    _BATCH_SIZE: int = 1000
    _MAX_BATCHES: int = 1000

    def __init__(
        self,
        db_provider: SessionProviderPort,
        *,
        batch_size: int = 1000,
        max_batches: int = 1000,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        if isinstance(batch_size, bool) or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        if isinstance(max_batches, bool) or max_batches <= 0:
            raise ValueError("max_batches must be a positive integer")
        self._db_provider = db_provider
        self._batch_size = batch_size
        self._max_batches = max_batches
        self._clock = clock

    async def cleanup_trace_events(self, retention_days: int) -> int:
        if retention_days < 0:
            raise ValueError("retention_days cannot be negative")
        now_utc = self._clock()
        if now_utc.tzinfo is None or now_utc.utcoffset() is None:
            raise ValueError("clock() must return a timezone-aware datetime")
        cutoff = now_utc.astimezone(UTC) - timedelta(days=retention_days)
        deleted_total = 0
        for _ in range(self._max_batches):
            async with self._db_provider.transaction() as session:
                subq = (
                    select(TraceEventRecord.id)
                    .where(TraceEventRecord.created_at_utc < cutoff)
                    .order_by(TraceEventRecord.created_at_utc, TraceEventRecord.id)
                    .limit(self._batch_size)
                    .with_for_update(skip_locked=True)
                )
                stmt = (
                    delete(TraceEventRecord)
                    .where(TraceEventRecord.id.in_(subq))
                    .returning(TraceEventRecord.id)
                )
                res = await session.execute(stmt)
                deleted = len(res.scalars().all())
                deleted_total += deleted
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
            retention_days=cmd.trace_retention_days
        )
        logger.info("trace_retention_cleanup_completed", trace_events_deleted=deleted)
        return CleanTraceRetentionResultDTO(trace_events_deleted=deleted)
