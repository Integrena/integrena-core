"""Unit tests for ported single-tenant strace lineage, TraceStageSpec, repository, and retention."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import ClassVar, cast

import pytest
from sqlalchemy import SQLColumnExpression
from sqlalchemy.ext.asyncio import AsyncSession

from database.provider import DatabaseProvider
from strace import (
    DEAD_LETTERED_TRACE_STATUS,
    CleanTraceRetentionCommand,
    CleanTraceRetentionUseCase,
    SqlAlchemyTraceRepository,
    SqlAlchemyTraceRetentionRepository,
    TracedAggregateRoot,
    TraceErrorDetails,
    TraceEvent,
    TraceEventRecord,
    TraceReplayMetadata,
    TraceRetentionRepositoryPort,
    TraceStageAttemptRow,
    TraceStageSpec,
    TraceStageSpecPort,
    TraceStatus,
    aggregate_trace_lineage_attempts,
    extract_deepest_lineage_context,
    trace_event_to_domain,
    trace_event_to_record,
)


@dataclass(kw_only=True, eq=False)
class _DummyTracedAggregate(TracedAggregateRoot):
    ID_PREFIX: ClassVar[str] = "ig_trc"


class _StubRetentionRepo(TraceRetentionRepositoryPort):
    def __init__(self, deleted: int) -> None:
        self._deleted = deleted
        self.last_days: int | None = None

    async def cleanup_trace_events(self, retention_days: int) -> int:
        self.last_days = retention_days
        return self._deleted


class _StubStageSpec(TraceStageSpecPort):
    def __init__(
        self,
        *,
        supports_lineage: bool,
        root_id: str | None,
        rows: list[TraceStageAttemptRow],
    ) -> None:
        self._supports_lineage = supports_lineage
        self._root_id = root_id
        self._rows = rows

    @property
    def supports_original_trace_lineage(self) -> bool:
        return self._supports_lineage

    def build_trace_exists_clause(
        self, *, trace_id_col: SQLColumnExpression[str]
    ) -> SQLColumnExpression[bool]:
        raise NotImplementedError

    async def resolve_root_trace_id(self, session: AsyncSession, *, trace_id: str) -> str | None:
        return self._root_id

    async def fetch_lineage_attempts(
        self, session: AsyncSession, *, root_trace_id: str
    ) -> list[TraceStageAttemptRow]:
        return list(self._rows)

    async def find_correlation_attempts(
        self, session: AsyncSession, *, correlation_id: str, limit: int
    ) -> list[TraceStageAttemptRow]:
        return [r for r in self._rows if r.correlation_id == correlation_id][:limit]

    async def fetch_attempts_for_trace_ids(
        self, session: AsyncSession, *, trace_ids: Sequence[str]
    ) -> list[TraceStageAttemptRow]:
        return [r for r in self._rows if r.trace_id in trace_ids]

    async def list_recent_attempts(
        self,
        session: AsyncSession,
        *,
        limit: int,
        status: TraceStatus | str | None = None,
        min_replay_count: int | None = None,
        downstream_specs: Sequence[TraceStageSpecPort] = (),
    ) -> list[TraceStageAttemptRow]:
        return list(self._rows)[:limit]


class _FakeAsyncSession(AsyncSession):
    def __init__(self) -> None:
        self.added: list[object] = []
        self.flushed = False

    def add(self, instance: object, _warn: bool = True) -> None:
        self.added.append(instance)

    async def flush(self, objects: Sequence[object] | None = None) -> None:
        self.flushed = True


def test_traced_aggregate_tracks_trace_events() -> None:
    agg = _DummyTracedAggregate(trace_id="ig_trc_1", correlation_id="MTR-1")
    evt = TraceEvent(
        id="ig_tev_1",
        trace_id="ig_trc_1",
        parent_trace_id="ig_trc_0",
        original_trace_id="ig_trc_0",
        correlation_id="MTR-1",
        event_type="RECEIVED",
        actor="hes_sftp",
        metadata={"batch_id": "ig_bat_1"},
    )
    agg.add_trace_event(evt)
    assert agg.trace_events == (evt,)
    agg.clear_trace_events()
    assert not agg.trace_events


def test_trace_event_mapper_round_trips_all_fields() -> None:
    evt = TraceEvent(
        id="ig_tev_2",
        trace_id="ig_trc_2",
        parent_trace_id="ig_trc_1",
        original_trace_id="ig_trc_0",
        correlation_id="SP-100",
        event_type="COMPLETED",
        actor="ami_worker",
        created_at=datetime(2026, 10, 31, 2, 0, tzinfo=UTC),
        metadata={"valid_rows": 100},
    )
    restored = trace_event_to_domain(trace_event_to_record(evt))
    assert restored == evt


def test_trace_error_details_serializes_non_null_fields() -> None:
    details = TraceErrorDetails(
        reason="HTTP_429",
        detail="SAP rate limit",
        response_status_code=429,
        failure_category="TRANSIENT",
        retry_after_seconds=45,
        next_attempt=2,
    )
    assert details.to_dict() == {
        "reason": "HTTP_429",
        "detail": "SAP rate limit",
        "response_status_code": 429,
        "failure_category": "TRANSIENT",
        "retry_after_seconds": 45,
        "next_attempt": 2,
    }
    assert TraceErrorDetails().to_dict() == {}


def test_lineage_aggregation_preserves_failure_dominance_within_stage() -> None:
    batch = [
        TraceStageAttemptRow(
            trace_id="trc_1",
            correlation_id="MTR-1",
            status=DEAD_LETTERED_TRACE_STATUS,
            primary_layer="egress",
            created_at="2026-10-31T01:00:00Z",
            replay_count=1,
        ),
        TraceStageAttemptRow(
            trace_id="trc_1",
            status=TraceStatus.FAILED,
            primary_layer="egress",
            replay_count=2,
        ),
        TraceStageAttemptRow(
            trace_id="trc_1",
            status=TraceStatus.COMPLETED,
            primary_layer="egress",
            replay_count=0,
        ),
        TraceStageAttemptRow(
            trace_id="trc_1",
            status=None,
            primary_layer="egress",
            replay_count=0,
        ),
    ]
    items = aggregate_trace_lineage_attempts(
        stage_batches_in_pipeline_order=(batch,),
        fallback_root_trace_id="trc_root",
    )
    assert len(items) == 1
    assert items[0].status == DEAD_LETTERED_TRACE_STATUS
    assert items[0].replay_count == 2
    assert items[0].original_trace_id == "trc_root"


def test_extract_deepest_lineage_context_falls_back_cleanly() -> None:
    empty = extract_deepest_lineage_context(
        trace_id="trc_root",
        stages_deepest_first=((), ()),
        fallback_correlation_id="corr_1",
    )
    assert empty.original_trace_id == "trc_root"
    assert empty.correlation_id == "corr_1"

    agg = _DummyTracedAggregate(
        trace_id="trc_child",
        parent_trace_id="trc_root",
        original_trace_id="trc_root",
        replay_count=1,
        correlation_id="corr_2",
    )
    resolved = extract_deepest_lineage_context(
        trace_id="trc_child",
        stages_deepest_first=((agg,),),
    )
    assert resolved.parent_trace_id == "trc_root"
    assert resolved.replay_count == 1
    assert (
        TraceReplayMetadata(
            parent_trace_id="trc_root", original_trace_id="trc_root", replay_count=1
        ).to_dict()["replay_count"]
        == 1
    )


def test_trace_stage_spec_builds_exists_clause() -> None:
    spec = TraceStageSpec(
        model_cls=TraceEventRecord,
        trace_id_col=TraceEventRecord.trace_id,
        original_trace_id_col=TraceEventRecord.original_trace_id,
        timestamp_col=TraceEventRecord.created_at_utc,
        static_status=TraceStatus.COMPLETED,
        to_attempt_row=lambda rec: TraceStageAttemptRow(
            trace_id=rec.trace_id,
            status=rec.event_type,
            primary_layer="trace",
        ),
    )
    assert spec.supports_original_trace_lineage is True
    exists_sql = str(spec.build_trace_exists_clause(trace_id_col=TraceEventRecord.trace_id))
    assert "EXISTS" in exists_sql


@pytest.mark.asyncio
async def test_trace_repository_orchestrates_multi_stage_specs() -> None:
    session = _FakeAsyncSession()
    row_root = TraceStageAttemptRow(
        trace_id="trc_root",
        correlation_id="MTR-42",
        status=TraceStatus.FAILED,
        primary_layer="bronze",
        created_at="2026-10-31T01:00:00Z",
        replay_count=0,
        original_trace_id="trc_root",
    )
    row_replay = TraceStageAttemptRow(
        trace_id="trc_replay_1",
        correlation_id="MTR-42",
        status=TraceStatus.COMPLETED,
        primary_layer="silver",
        created_at="2026-10-31T02:00:00Z",
        replay_count=1,
        parent_trace_id="trc_root",
        original_trace_id="trc_root",
    )
    stage_1 = _StubStageSpec(supports_lineage=True, root_id="trc_root", rows=[row_root, row_replay])
    stage_2 = _StubStageSpec(supports_lineage=False, root_id=None, rows=[row_replay])

    repo = SqlAlchemyTraceRepository(session, stage_specs=(stage_1, stage_2))
    assert await repo.resolve_root_trace_id("trc_replay_1") == "trc_root"

    lineage = await repo.get_trace_lineage("trc_replay_1")
    assert [item.trace_id for item in lineage] == ["trc_root", "trc_replay_1"]

    by_corr = await repo.find_traces_by_correlation_id("MTR-42", limit=10)
    assert len(by_corr) == 2
    assert await repo.find_traces_by_correlation_id("MISSING") == []

    recent = await repo.list_recent_traces(status=TraceStatus.COMPLETED, min_replay_count=1)
    assert len(recent) == 1
    assert recent[0].trace_id == "trc_replay_1"

    assert await repo.list_trace_events_by_trace_ids([]) == {}
    evt = TraceEvent(id="ig_tev_9", trace_id="trc_root", event_type="RECEIVED", actor="sys")
    await repo.save_trace_event(evt)
    await repo.save_all_trace_events([])
    await repo.save_all_trace_events([evt])
    assert len(session.added) == 2


@pytest.mark.asyncio
async def test_clean_trace_retention_use_case_prunes_expired_events() -> None:
    repo = _StubRetentionRepo(deleted=250)
    use_case = CleanTraceRetentionUseCase(repo)
    res = await use_case.execute(CleanTraceRetentionCommand(trace_retention_days=30))
    assert res.trace_events_deleted == 250
    assert repo.last_days == 30

    with pytest.raises(ValueError, match="negative"):
        await use_case.execute(CleanTraceRetentionCommand(trace_retention_days=-1))


class _ChunkScalars:
    def __init__(self, ids: list[str]) -> None:
        self._ids = ids

    def all(self) -> list[str]:
        return self._ids


class _ChunkResult:
    def __init__(self, ids: list[str]) -> None:
        self._ids = ids

    def scalars(self) -> _ChunkScalars:
        return _ChunkScalars(self._ids)


class _ChunkedRetentionSession:
    def __init__(self, chunks: list[list[str]]) -> None:
        self._chunks = list(chunks)
        self.commits = 0

    async def execute(self, statement: object, *args: object, **kwargs: object) -> _ChunkResult:
        _ = (statement, args, kwargs)
        return _ChunkResult(self._chunks.pop(0) if self._chunks else [])

    async def commit(self) -> None:
        self.commits += 1


class _StubRetentionDbProvider(DatabaseProvider):
    def __init__(self, session: _ChunkedRetentionSession) -> None:
        self._session = session

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        yield cast(AsyncSession, self._session)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        yield cast(AsyncSession, self._session)
        await self._session.commit()


@pytest.mark.unit
async def test_sqlalchemy_trace_retention_repository_deletes_in_bounded_chunks() -> None:
    session = _ChunkedRetentionSession([["id1", "id2"], ["id3"]])
    repo = SqlAlchemyTraceRetentionRepository(_StubRetentionDbProvider(session), batch_size=2)
    deleted = await repo.cleanup_trace_events(retention_days=30)
    assert deleted == 3
    assert session.commits == 2

    with pytest.raises(ValueError, match="negative"):
        await repo.cleanup_trace_events(retention_days=-1)


@pytest.mark.unit
@pytest.mark.parametrize("bad_batch_size", [0, -5, True])
def test_sqlalchemy_trace_retention_repository_rejects_non_positive_batch_size(
    bad_batch_size: int,
) -> None:
    session = _ChunkedRetentionSession([])
    with pytest.raises(ValueError, match="positive integer"):
        SqlAlchemyTraceRetentionRepository(
            _StubRetentionDbProvider(session), batch_size=bad_batch_size
        )
