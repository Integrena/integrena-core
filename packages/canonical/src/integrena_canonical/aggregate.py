"""Pure DDD AggregateRoot base class for Integrena domain models."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import ClassVar

from integrena_canonical.events.domain_events import DomainEvent
from integrena_canonical.ids import generate_id


@dataclass(kw_only=True, eq=False)
class AggregateRoot:
    """Base class for DDD Aggregates recording domain events for atomic persistence."""

    ID_PREFIX: ClassVar[str]

    _domain_events: list[DomainEvent] = field(
        default_factory=list,
        init=False,
        repr=False,
        hash=False,
        compare=False,
    )

    @classmethod
    def new_id(cls) -> str:
        return generate_id(cls.ID_PREFIX)

    @property
    def domain_events(self) -> list[DomainEvent]:
        return self._domain_events

    def add_domain_event(self, event: DomainEvent) -> None:
        self._domain_events.append(event)

    def clear_domain_events(self) -> None:
        self._domain_events.clear()

    def pull_domain_events(self) -> list[DomainEvent]:
        """Atomically drain and return all pending domain events."""
        events = list(self._domain_events)
        self._domain_events.clear()
        return events
