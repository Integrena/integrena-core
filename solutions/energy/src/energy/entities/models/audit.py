"""Energy Operations Cockpit read snapshots and Energy-specific audit actions."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class EnergyAuditAction(StrEnum):
    """Energy-specific operator mutation actions recorded in platform audit_log."""

    QUARANTINE_REPROCESS = "QUARANTINE_REPROCESS"
    EXTRACTION_SLICE_REPLAY = "EXTRACTION_SLICE_REPLAY"
    CALENDAR_EVENT_CREATE = "CALENDAR_EVENT_CREATE"
    CALENDAR_EVENT_DELETE = "CALENDAR_EVENT_DELETE"
    DISCONNECT_BATCH_CANCEL = "DISCONNECT_BATCH_CANCEL"


@dataclass(frozen=True)
class EnergyHealthMetricsSnapshot:
    """Aggregated 24-hour Energy-only health counters composed with platform delivery counts at API."""

    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    active_extraction_jobs: int
    open_meter_events: int
    escalated_meter_events: int
    duplicate_rows_24h: int = 0
    open_outage_events: int = 0
    escalated_outage_events_24h: int = 0
    outage_events_24h: int = 0


@dataclass(frozen=True)
class OpsHealthMetricsSnapshot:
    """Aggregated 24-hour operational health counters for the Energy Operations Cockpit."""

    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    active_extraction_jobs: int
    open_meter_events: int
    escalated_meter_events: int
    failed_deliveries_24h: int
    duplicate_rows_24h: int = 0
    open_outage_events: int = 0
    escalated_outage_events_24h: int = 0
    outage_events_24h: int = 0


@dataclass(frozen=True)
class OrphanCheckSummary:
    """Async cross-entity business-key referential integrity check result (zero DB FKs)."""

    check_key: str
    label: str
    source_entity_key: str
    target_entity_key: str
    orphan_count: int
    sample_keys: tuple[str, ...] = ()
