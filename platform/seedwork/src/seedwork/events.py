"""Pure frozen dataclass base DomainEvent for DDD aggregates."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import ClassVar

from seedwork.ids import generate_id

DOMAIN_EVENT_ID_PREFIX = "evt"


@dataclass(frozen=True)
class DomainEvent:
    """Immutable base domain event recorded on DDD Aggregate Roots."""

    ID_PREFIX: ClassVar[str] = DOMAIN_EVENT_ID_PREFIX

    event_type: str
    aggregate_id: str
    event_id: str = field(default="")
    occurred_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        if not self.event_type.strip():
            raise ValueError("DomainEvent.event_type must be non-empty.")
        if not self.aggregate_id.strip():
            raise ValueError("DomainEvent.aggregate_id must be non-empty.")
        resolved_event_id = self.event_id.strip() if self.event_id else generate_id(self.ID_PREFIX)
        if not resolved_event_id:
            raise ValueError("DomainEvent.event_id must be non-empty.")
        if self.occurred_at_utc.tzinfo is None or self.occurred_at_utc.utcoffset() is None:
            raise ValueError("DomainEvent.occurred_at_utc must be timezone-aware.")
        object.__setattr__(self, "event_id", resolved_event_id)
        object.__setattr__(self, "occurred_at_utc", self.occurred_at_utc.astimezone(UTC))
