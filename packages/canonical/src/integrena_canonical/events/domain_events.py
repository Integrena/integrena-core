"""Pure frozen dataclass domain events for Integrena bounded contexts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime

from integrena_canonical.ids import IdPrefix, generate_id


@dataclass(frozen=True)
class DomainEvent:
    """Immutable base domain event recorded on DDD Aggregate Roots."""

    event_type: str
    aggregate_id: str
    event_id: str = field(default_factory=lambda: generate_id(IdPrefix.DOMAIN_EVENT))
    occurred_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))


@dataclass(frozen=True)
class MeterAssetRegistered(DomainEvent):
    """Emitted when a new authoritative MeterAsset version becomes active."""

    meter_serial: str = ""
    hes_vendor: str = ""


@dataclass(frozen=True)
class BatchManifestNormalized(DomainEvent):
    """Emitted when a Bronze AMI batch reaches balanced Silver + Quarantine state."""

    valid_row_count: int = 0
    quarantined_row_count: int = 0
    duplicate_row_count: int = 0
