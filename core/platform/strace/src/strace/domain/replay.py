"""Canonical domain result DTOs for business execution replay."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, kw_only=True)
class TraceReplayResultDTO:
    """Outcome of replaying or modify-and-replaying a single business trace."""

    original_trace_id: str
    parent_trace_id: str
    new_trace_id: str
    stage: str
    replay_count: int
    correlation_id: str | None = None


@dataclass(frozen=True, kw_only=True)
class TraceBulkReplayFailureItemDTO:
    """Per-trace error item for a trace that failed during a bulk replay."""

    trace_id: str
    error_code: str
    message: str


@dataclass(frozen=True, kw_only=True)
class TraceBulkReplayResultDTO:
    """Aggregated outcome of a batch trace replay operation."""

    stage: str
    replayed_count: int
    succeeded_trace_ids: tuple[str, ...]
    new_trace_ids: tuple[str, ...]
    failed_items: tuple[TraceBulkReplayFailureItemDTO, ...] = ()
