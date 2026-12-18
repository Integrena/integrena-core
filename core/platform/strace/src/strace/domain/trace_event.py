"""Core TraceEvent value objects and TracedAggregateRoot(single-tenant)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime

from seedwork import AggregateRoot, JsonDict, ReadOnlyJsonValue, freeze_json_mapping

TRACE_ID_PREFIX = "ig_trc"
TRACE_EVENT_ID_PREFIX = "ig_tev"


@dataclass(frozen=True, kw_only=True)
class TraceEvent:
    """Immutable audit ledger trace event attached to a workflow or aggregate execution."""

    id: str
    trace_id: str
    event_type: str
    actor: str
    parent_trace_id: str | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    metadata: Mapping[str, ReadOnlyJsonValue] | None = field(default=None, hash=False)

    def __post_init__(self) -> None:
        if (
            not self.id.strip()
            or not self.trace_id.strip()
            or not self.event_type.strip()
            or not self.actor.strip()
        ):
            raise ValueError("TraceEvent id, trace_id, event_type, and actor must be non-empty.")
        if self.created_at.tzinfo is None or self.created_at.utcoffset() is None:
            raise ValueError("TraceEvent.created_at must be timezone-aware UTC.")
        object.__setattr__(self, "created_at", self.created_at.astimezone(UTC))
        if self.metadata is not None:
            object.__setattr__(self, "metadata", freeze_json_mapping(self.metadata))


@dataclass(kw_only=True, eq=False)
class TracedAggregateRoot(AggregateRoot):
    """Base DDD Aggregate carrying immutable trace events and replay lineage."""

    trace_id: str
    correlation_id: str | None = None
    parent_trace_id: str | None = None
    original_trace_id: str | None = None
    replay_count: int = 0

    _trace_events: list[TraceEvent] = field(
        default_factory=list, init=False, repr=False, hash=False, compare=False
    )

    @property
    def trace_events(self) -> tuple[TraceEvent, ...]:
        return tuple(self._trace_events)

    def add_trace_event(self, event: TraceEvent) -> None:
        self._trace_events.append(event)

    def clear_trace_events(self) -> None:
        self._trace_events.clear()


@dataclass(frozen=True, kw_only=True)
class TraceErrorDetails:
    """Structured error context attached to a failed or retried TraceEvent."""

    reason: str | None = None
    detail: str | None = None
    response_status_code: int | None = None
    failure_category: str | None = None
    retry_after_seconds: int | None = None
    next_attempt: int | None = None

    def to_dict(self) -> JsonDict:
        payload: JsonDict = {}
        if self.reason is not None:
            payload["reason"] = self.reason
        if self.detail is not None:
            payload["detail"] = self.detail
        if self.response_status_code is not None:
            payload["response_status_code"] = self.response_status_code
        if self.failure_category is not None:
            payload["failure_category"] = self.failure_category
        if self.retry_after_seconds is not None:
            payload["retry_after_seconds"] = self.retry_after_seconds
        if self.next_attempt is not None:
            payload["next_attempt"] = self.next_attempt
        return payload
