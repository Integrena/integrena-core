"""Single-tenant multi-stage SQLAlchemy TraceEvent & lineage repository."""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from integrena_runtime.db.models import TraceEventRecord
from integrena_runtime.strace.domain.enums import TraceStatus
from integrena_runtime.strace.domain.lineage import (
    TraceLineageItemDTO,
    TraceStageAttemptRow,
    aggregate_trace_lineage_attempts,
)
from integrena_runtime.strace.domain.trace_event import TraceEvent
from integrena_runtime.strace.orm import TraceStageSpecPort
from integrena_runtime.strace.ports import TraceRepositoryPort


def trace_event_to_domain(record: TraceEventRecord) -> TraceEvent:
    """Explicit dot-notation mapper from TraceEventRecord to TraceEvent."""
    return TraceEvent(
        id=record.id,
        trace_id=record.trace_id,
        parent_trace_id=record.parent_trace_id,
        original_trace_id=record.original_trace_id,
        correlation_id=record.correlation_id,
        event_type=record.event_type,
        actor=record.actor,
        created_at=record.created_at_utc,
        metadata=dict(record.metadata_json) if record.metadata_json is not None else None,
    )


def trace_event_to_record(event: TraceEvent) -> TraceEventRecord:
    """Explicit dot-notation mapper from TraceEvent to TraceEventRecord."""
    return TraceEventRecord(
        id=event.id,
        trace_id=event.trace_id,
        parent_trace_id=event.parent_trace_id,
        original_trace_id=event.original_trace_id,
        correlation_id=event.correlation_id,
        event_type=event.event_type,
        actor=event.actor,
        metadata_json=dict(event.metadata) if event.metadata is not None else None,
        created_at_utc=event.created_at,
    )


class SqlAlchemyTraceRepository(TraceRepositoryPort):
    """Single-tenant PostgreSQL repository for trace events and multi-stage lineage trees."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        stage_specs: Sequence[TraceStageSpecPort] = (),
    ) -> None:
        self._session = session
        self._stage_specs = tuple(stage_specs)

    async def list_trace_events(self, trace_id: str) -> list[TraceEvent]:
        stmt = (
            select(TraceEventRecord)
            .where(TraceEventRecord.trace_id == trace_id)
            .order_by(TraceEventRecord.created_at_utc.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return [trace_event_to_domain(row) for row in rows]

    async def list_trace_events_by_trace_ids(
        self, trace_ids: Sequence[str]
    ) -> dict[str, list[TraceEvent]]:
        if not trace_ids:
            return {}
        stmt = (
            select(TraceEventRecord)
            .where(TraceEventRecord.trace_id.in_(trace_ids))
            .order_by(TraceEventRecord.created_at_utc.asc())
        )
        grouped: dict[str, list[TraceEvent]] = {}
        for row in (await self._session.execute(stmt)).scalars().all():
            event = trace_event_to_domain(row)
            grouped.setdefault(event.trace_id, []).append(event)
        return grouped

    async def save_trace_event(self, event: TraceEvent) -> None:
        self._session.add(trace_event_to_record(event))
        await self._session.flush()

    async def save_all_trace_events(self, events: Sequence[TraceEvent]) -> None:
        if not events:
            return
        for event in events:
            self._session.add(trace_event_to_record(event))
        await self._session.flush()

    async def resolve_root_trace_id(self, trace_id: str) -> str:
        for spec in reversed(self._stage_specs):
            root_id = await spec.resolve_root_trace_id(self._session, trace_id=trace_id)
            if root_id:
                return root_id
        stmt = (
            select(TraceEventRecord.original_trace_id)
            .where(
                TraceEventRecord.trace_id == trace_id,
                TraceEventRecord.original_trace_id.is_not(None),
            )
            .limit(1)
        )
        found = (await self._session.execute(stmt)).scalar_one_or_none()
        return str(found) if found else trace_id

    async def get_trace_lineage(self, trace_id: str) -> list[TraceLineageItemDTO]:
        root_id = await self.resolve_root_trace_id(trace_id)
        if self._stage_specs:
            family_ids: set[str] = {root_id}
            first_pass: list[list[TraceStageAttemptRow] | None] = []
            for spec in self._stage_specs:
                if spec.supports_original_trace_lineage:
                    attempts = await spec.fetch_lineage_attempts(
                        self._session, root_trace_id=root_id
                    )
                    family_ids.update(row.trace_id for row in attempts)
                    first_pass.append(attempts)
                else:
                    first_pass.append(None)
            ordered_ids = sorted(family_ids)
            stage_batches: list[Sequence[TraceStageAttemptRow]] = []
            for spec, cached in zip(self._stage_specs, first_pass, strict=True):
                if cached is not None:
                    stage_batches.append(cached)
                else:
                    stage_batches.append(
                        await spec.fetch_attempts_for_trace_ids(
                            self._session, trace_ids=ordered_ids
                        )
                    )
            items = aggregate_trace_lineage_attempts(
                stage_batches_in_pipeline_order=tuple(stage_batches),
                fallback_root_trace_id=root_id,
            )
            return sorted(items, key=lambda item: (item.replay_count, str(item.created_at or "")))

        stmt = (
            select(TraceEventRecord)
            .where(
                or_(
                    TraceEventRecord.trace_id == root_id,
                    TraceEventRecord.original_trace_id == root_id,
                )
            )
            .order_by(TraceEventRecord.created_at_utc.asc())
        )
        rows = [
            TraceStageAttemptRow(
                trace_id=rec.trace_id,
                parent_trace_id=rec.parent_trace_id,
                original_trace_id=rec.original_trace_id or root_id,
                correlation_id=rec.correlation_id,
                status=rec.event_type,
                primary_layer="trace",
                created_at=rec.created_at_utc,
            )
            for rec in (await self._session.execute(stmt)).scalars().all()
        ]
        items = aggregate_trace_lineage_attempts(
            stage_batches_in_pipeline_order=(rows,),
            fallback_root_trace_id=root_id,
        )
        return sorted(items, key=lambda item: (item.replay_count, str(item.created_at or "")))

    async def find_traces_by_correlation_id(
        self, correlation_id: str, *, limit: int = 50
    ) -> list[TraceLineageItemDTO]:
        if self._stage_specs:
            candidate_ids: list[str] = []
            seen: set[str] = set()
            for spec in self._stage_specs:
                for attempt in await spec.find_correlation_attempts(
                    self._session, correlation_id=correlation_id, limit=limit
                ):
                    if attempt.trace_id not in seen:
                        seen.add(attempt.trace_id)
                        candidate_ids.append(attempt.trace_id)
            if not candidate_ids:
                return []
            batches: list[Sequence[TraceStageAttemptRow]] = [
                await spec.fetch_attempts_for_trace_ids(self._session, trace_ids=candidate_ids)
                for spec in self._stage_specs
            ]
            items = aggregate_trace_lineage_attempts(stage_batches_in_pipeline_order=tuple(batches))
            return sorted(items, key=lambda item: str(item.created_at or ""), reverse=True)[:limit]

        stmt = (
            select(TraceEventRecord)
            .where(TraceEventRecord.correlation_id == correlation_id)
            .order_by(TraceEventRecord.created_at_utc.desc())
            .limit(limit)
        )
        rows = [
            TraceStageAttemptRow(
                trace_id=rec.trace_id,
                parent_trace_id=rec.parent_trace_id,
                original_trace_id=rec.original_trace_id,
                correlation_id=rec.correlation_id,
                status=rec.event_type,
                primary_layer="trace",
                created_at=rec.created_at_utc,
            )
            for rec in (await self._session.execute(stmt)).scalars().all()
        ]
        return aggregate_trace_lineage_attempts(stage_batches_in_pipeline_order=(rows,))[:limit]

    async def list_recent_traces(
        self,
        *,
        status: TraceStatus | str | None = None,
        min_replay_count: int | None = None,
        limit: int = 50,
    ) -> list[TraceLineageItemDTO]:
        if self._stage_specs:
            candidate_ids: list[str] = []
            seen: set[str] = set()
            for idx, spec in enumerate(self._stage_specs):
                for attempt in await spec.list_recent_attempts(
                    self._session,
                    limit=limit,
                    status=status,
                    min_replay_count=min_replay_count,
                    downstream_specs=self._stage_specs[idx + 1 :],
                ):
                    if attempt.trace_id not in seen:
                        seen.add(attempt.trace_id)
                        candidate_ids.append(attempt.trace_id)
            if not candidate_ids:
                return []
            batches: list[Sequence[TraceStageAttemptRow]] = [
                await spec.fetch_attempts_for_trace_ids(self._session, trace_ids=candidate_ids)
                for spec in self._stage_specs
            ]
            items = aggregate_trace_lineage_attempts(stage_batches_in_pipeline_order=tuple(batches))
        else:
            stmt = (
                select(TraceEventRecord)
                .order_by(TraceEventRecord.created_at_utc.desc())
                .limit(limit * 4)
            )
            rows = [
                TraceStageAttemptRow(
                    trace_id=rec.trace_id,
                    parent_trace_id=rec.parent_trace_id,
                    original_trace_id=rec.original_trace_id,
                    correlation_id=rec.correlation_id,
                    status=rec.event_type,
                    primary_layer="trace",
                    created_at=rec.created_at_utc,
                )
                for rec in (await self._session.execute(stmt)).scalars().all()
            ]
            items = aggregate_trace_lineage_attempts(stage_batches_in_pipeline_order=(rows,))

        filtered = [
            item
            for item in items
            if (status is None or str(item.status) == str(status))
            and (min_replay_count is None or item.replay_count >= min_replay_count)
        ]
        return sorted(filtered, key=lambda item: str(item.created_at or ""), reverse=True)[:limit]
