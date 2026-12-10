"""Storm outage event, outage record, and feeder-grouped escalation domain models."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from canonical.enums import OutageSeverity, OutageStatus
from canonical.ids import IdPrefix
from seedwork import generate_id


@dataclass(frozen=True)
class OutageEvent:
    """Inbound Last-Gasp or power-outage telemetry event."""

    external_outage_id: str
    meter_serial: str
    hes_vendor: str
    detected_at_utc: datetime
    severity: OutageSeverity
    service_point_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None


@dataclass(frozen=True)
class OutageRecord:
    """Authoritative grid outage state persisted in PostgreSQL."""

    id: str
    external_outage_id: str
    meter_serial: str
    hes_vendor: str
    severity: OutageSeverity
    status: OutageStatus
    detected_at_utc: datetime
    service_point_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None
    escalation_group_workflow_id: str | None = None
    escalation_lease_expires_at_utc: datetime | None = None
    escalated_at_utc: datetime | None = None
    restored_at_utc: datetime | None = None

    @classmethod
    def open_from_event(cls, event: OutageEvent, *, outage_id: str | None = None) -> OutageRecord:
        return cls(
            id=outage_id or generate_id(IdPrefix.OUTAGE),
            external_outage_id=event.external_outage_id,
            meter_serial=event.meter_serial,
            hes_vendor=event.hes_vendor,
            severity=event.severity,
            status=OutageStatus.OPEN,
            detected_at_utc=event.detected_at_utc,
            service_point_id=event.service_point_id,
            transformer_id=event.transformer_id,
            feeder_id=event.feeder_id,
        )


@dataclass(frozen=True)
class FeederOutageGroup:
    """Aggregated storm outage group escalated by feeder/transformer (1 workflow per group)."""

    feeder_id: str
    outage_ids: tuple[str, ...]

    @property
    def affected_count(self) -> int:
        return len(self.outage_ids)
