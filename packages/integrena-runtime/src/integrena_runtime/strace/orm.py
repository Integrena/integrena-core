"""Single-tenant SQLAlchemy stage lineage specs."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from sqlalchemy import Integer, SQLColumnExpression, String, exists, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute, Mapped, declared_attr, mapped_column

from integrena_runtime.strace.domain.enums import TERMINAL_FAILURE_TRACE_STATUSES, TraceStatus
from integrena_runtime.strace.domain.lineage import TraceStageAttemptRow


class TraceLineageMixin:
    """Core trace lineage columns shared across operational stage tables."""

    @declared_attr
    def trace_id(cls) -> Mapped[str]:
        return mapped_column(String(128), nullable=False, index=True)

    @declared_attr
    def parent_trace_id(cls) -> Mapped[str | None]:
        return mapped_column(String(128), nullable=True)

    @declared_attr
    def original_trace_id(cls) -> Mapped[str | None]:
        return mapped_column(String(128), nullable=True, index=True)

    @declared_attr
    def replay_count(cls) -> Mapped[int]:
        return mapped_column(Integer, nullable=False, server_default=text("0"), default=0)


class TraceableMixin(TraceLineageMixin):
    """Standard columns for tables participating in distributed business tracing."""

    @declared_attr
    def correlation_id(cls) -> Mapped[str | None]:
        return mapped_column(String(255), nullable=True, index=True)


class TraceStageSpecPort(Protocol):
    """Polymorphic IoC port for querying any pipeline stage table in lineage lookups."""

    @property
    def supports_original_trace_lineage(self) -> bool: ...

    def build_trace_exists_clause(
        self, *, trace_id_col: SQLColumnExpression[str]
    ) -> SQLColumnExpression[bool]: ...

    async def resolve_root_trace_id(
        self, session: AsyncSession, *, trace_id: str
    ) -> str | None: ...

    async def fetch_lineage_attempts(
        self, session: AsyncSession, *, root_trace_id: str
    ) -> list[TraceStageAttemptRow]: ...

    async def find_correlation_attempts(
        self, session: AsyncSession, *, correlation_id: str, limit: int
    ) -> list[TraceStageAttemptRow]: ...

    async def fetch_attempts_for_trace_ids(
        self, session: AsyncSession, *, trace_ids: Sequence[str]
    ) -> list[TraceStageAttemptRow]: ...

    async def list_recent_attempts(
        self,
        session: AsyncSession,
        *,
        limit: int,
        status: TraceStatus | str | None = None,
        min_replay_count: int | None = None,
        downstream_specs: Sequence[TraceStageSpecPort] = (),
    ) -> list[TraceStageAttemptRow]: ...


@dataclass(frozen=True, kw_only=True)
class TraceStageSpec[TOrm](TraceStageSpecPort):
    """Declarative specification for a stage ORM table participating in multi-stage lineage."""

    model_cls: type[TOrm]
    trace_id_col: SQLColumnExpression[str]
    timestamp_col: InstrumentedAttribute[datetime]
    to_attempt_row: Callable[[TOrm], TraceStageAttemptRow]
    original_trace_id_col: SQLColumnExpression[str | None] | None = None
    replay_count_col: SQLColumnExpression[int] | None = None
    correlation_cols: tuple[InstrumentedAttribute[str | None], ...] = ()
    status_col: SQLColumnExpression[str] | None = None
    static_status: TraceStatus | str | None = None
    extra_where: tuple[SQLColumnExpression[bool], ...] = ()

    @property
    def supports_original_trace_lineage(self) -> bool:
        return self.original_trace_id_col is not None

    def build_trace_exists_clause(
        self, *, trace_id_col: SQLColumnExpression[str]
    ) -> SQLColumnExpression[bool]:
        stmt = select(1).where(self.trace_id_col == trace_id_col, *self.extra_where)
        return exists(stmt)

    async def resolve_root_trace_id(self, session: AsyncSession, *, trace_id: str) -> str | None:
        if self.original_trace_id_col is None:
            return None
        stmt = (
            select(self.original_trace_id_col)
            .where(self.trace_id_col == trace_id, *self.extra_where)
            .limit(1)
        )
        root_id = (await session.execute(stmt)).scalar_one_or_none()
        return str(root_id) if root_id else None

    async def fetch_lineage_attempts(
        self, session: AsyncSession, *, root_trace_id: str
    ) -> list[TraceStageAttemptRow]:
        predicate: SQLColumnExpression[bool] = (
            or_(
                self.trace_id_col == root_trace_id,
                self.original_trace_id_col == root_trace_id,
            )
            if self.original_trace_id_col is not None
            else (self.trace_id_col == root_trace_id)
        )
        stmt = (
            select(self.model_cls)
            .where(predicate, *self.extra_where)
            .order_by(self.timestamp_col.asc())
        )
        rows = (await session.execute(stmt)).scalars().all()
        return [self.to_attempt_row(row) for row in rows]

    async def fetch_attempts_for_trace_ids(
        self, session: AsyncSession, *, trace_ids: Sequence[str]
    ) -> list[TraceStageAttemptRow]:
        if not trace_ids:
            return []
        stmt = (
            select(self.model_cls)
            .where(self.trace_id_col.in_(trace_ids), *self.extra_where)
            .order_by(self.timestamp_col.asc())
        )
        rows = (await session.execute(stmt)).scalars().all()
        return [self.to_attempt_row(row) for row in rows]

    async def find_correlation_attempts(
        self, session: AsyncSession, *, correlation_id: str, limit: int
    ) -> list[TraceStageAttemptRow]:
        predicates = [self.trace_id_col == correlation_id]
        if self.correlation_cols:
            predicates.extend(col == correlation_id for col in self.correlation_cols)
        stmt = (
            select(self.trace_id_col)
            .where(or_(*predicates), *self.extra_where)
            .group_by(self.trace_id_col)
            .order_by(func.max(self.timestamp_col).desc())
            .limit(limit)
        )
        matched_ids = list((await session.execute(stmt)).scalars().all())
        return await self.fetch_attempts_for_trace_ids(session, trace_ids=matched_ids)

    def _matches_static_status(self, status: TraceStatus | str) -> bool:
        if self.status_col is not None:
            return True
        return self.static_status is not None and str(self.static_status) == str(status)

    async def list_recent_attempts(
        self,
        session: AsyncSession,
        *,
        limit: int,
        status: TraceStatus | str | None = None,
        min_replay_count: int | None = None,
        downstream_specs: Sequence[TraceStageSpecPort] = (),
    ) -> list[TraceStageAttemptRow]:
        if (
            min_replay_count is not None
            and min_replay_count > 0
            and self.replay_count_col is None
            and status is None
        ):
            return []
        if status is not None and not self._matches_static_status(status):
            return []
        stmt = select(self.trace_id_col).where(*self.extra_where)
        if min_replay_count is not None and self.replay_count_col is not None:
            stmt = stmt.where(self.replay_count_col >= min_replay_count)
        if status is not None:
            status_val = status.value if isinstance(status, TraceStatus) else str(status)
            if self.status_col is not None:
                stmt = stmt.where(self.status_col == status_val)
            if status_val not in TERMINAL_FAILURE_TRACE_STATUSES:
                for downstream in downstream_specs:
                    stmt = stmt.where(
                        ~downstream.build_trace_exists_clause(trace_id_col=self.trace_id_col)
                    )
        stmt = (
            stmt.group_by(self.trace_id_col)
            .order_by(func.max(self.timestamp_col).desc())
            .limit(limit)
        )
        matched_ids = list((await session.execute(stmt)).scalars().all())
        return await self.fetch_attempts_for_trace_ids(session, trace_ids=matched_ids)
