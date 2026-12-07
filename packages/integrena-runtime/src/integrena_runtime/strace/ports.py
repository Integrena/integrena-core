"""Outbound ports for trace persistence and chunked retention cleanup (single-tenant)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from integrena_runtime.strace.domain.enums import TraceStatus
from integrena_runtime.strace.domain.lineage import TraceLineageItemDTO
from integrena_runtime.strace.domain.trace_event import TraceEvent


class TraceRepositoryPort(Protocol):
    """Port for querying trace events, replay lineage trees, and correlation keys."""

    async def list_trace_events(self, trace_id: str) -> list[TraceEvent]: ...

    async def list_trace_events_by_trace_ids(
        self, trace_ids: Sequence[str]
    ) -> dict[str, list[TraceEvent]]: ...

    async def save_trace_event(self, event: TraceEvent) -> None: ...

    async def save_all_trace_events(self, events: Sequence[TraceEvent]) -> None: ...

    async def resolve_root_trace_id(self, trace_id: str) -> str: ...

    async def get_trace_lineage(self, trace_id: str) -> list[TraceLineageItemDTO]: ...

    async def find_traces_by_correlation_id(
        self, correlation_id: str, *, limit: int = 50
    ) -> list[TraceLineageItemDTO]: ...

    async def list_recent_traces(
        self,
        *,
        status: TraceStatus | str | None = None,
        min_replay_count: int | None = None,
        limit: int = 50,
    ) -> list[TraceLineageItemDTO]: ...


class TraceRetentionRepositoryPort(Protocol):
    """Port for chunked pruning of expired trace_events."""

    async def cleanup_trace_events(self, retention_days: int) -> int: ...
