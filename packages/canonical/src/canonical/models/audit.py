"""Immutable operator audit log domain model for regulatory & NERC CIP traceability."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType

from canonical.ids import IdPrefix
from seedwork import generate_id

_EMPTY_METADATA: Mapping[str, str] = MappingProxyType({})


class OperatorAuditAction(StrEnum):
    """Canonical operator mutation actions persisted in the immutable NERC CIP audit log."""

    QUARANTINE_REPROCESS = "QUARANTINE_REPROCESS"
    EXTRACTION_SLICE_REPLAY = "EXTRACTION_SLICE_REPLAY"
    DELIVERY_REPLAY = "DELIVERY_REPLAY"
    REPLAY_EXECUTE = "REPLAY_EXECUTE"
    CONNECTION_CREATE = "CONNECTION_CREATE"
    CONNECTION_UPDATE = "CONNECTION_UPDATE"
    CONNECTION_DELETE = "CONNECTION_DELETE"
    CONNECTION_ENTITY_UPDATE = "CONNECTION_ENTITY_UPDATE"
    CONNECTION_ENTITY_REMOVE = "CONNECTION_ENTITY_REMOVE"
    CONNECTION_SYNC_TRIGGER = "CONNECTION_SYNC_TRIGGER"
    CONNECTION_SYNC_STOP = "CONNECTION_SYNC_STOP"
    CONNECTION_CHECKPOINT_RESET = "CONNECTION_CHECKPOINT_RESET"
    WORKFLOW_CANCEL = "WORKFLOW_CANCEL"
    WORKFLOW_TERMINATE = "WORKFLOW_TERMINATE"
    SCHEDULE_PAUSE = "SCHEDULE_PAUSE"
    SCHEDULE_UNPAUSE = "SCHEDULE_UNPAUSE"
    SCHEDULE_TRIGGER = "SCHEDULE_TRIGGER"
    NOTIFICATION_DELIVERY_RETRY = "NOTIFICATION_DELIVERY_RETRY"
    NOTIFICATION_ROUTE_UPSERT = "NOTIFICATION_ROUTE_UPSERT"
    NOTIFICATION_ROUTE_DELETE = "NOTIFICATION_ROUTE_DELETE"
    NOTIFICATION_TEST_SEND = "NOTIFICATION_TEST_SEND"
    NOTIFICATION_PREFERENCE_UPDATE = "NOTIFICATION_PREFERENCE_UPDATE"
    PII_RECORD_VIEW = "PII_RECORD_VIEW"
    WEBHOOK_ENDPOINT_CREATE = "WEBHOOK_ENDPOINT_CREATE"
    WEBHOOK_ENDPOINT_UPDATE = "WEBHOOK_ENDPOINT_UPDATE"
    WEBHOOK_ENDPOINT_DELETE = "WEBHOOK_ENDPOINT_DELETE"
    WEBHOOK_ROUTE_CREATE = "WEBHOOK_ROUTE_CREATE"
    WEBHOOK_ROUTE_DELETE = "WEBHOOK_ROUTE_DELETE"
    WEBHOOK_SECRET_ROTATE = "WEBHOOK_SECRET_ROTATE"
    DISCONNECT_POLICY_UPDATE = "DISCONNECT_POLICY_UPDATE"
    CALENDAR_EVENT_CREATE = "CALENDAR_EVENT_CREATE"
    CALENDAR_EVENT_DELETE = "CALENDAR_EVENT_DELETE"
    DISCONNECT_BATCH_CANCEL = "DISCONNECT_BATCH_CANCEL"


@dataclass(frozen=True)
class OpsHealthMetricsSnapshot:
    """Aggregated 24-hour operational health counters for the Energy Operations Cockpit."""

    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    active_extraction_jobs: int
    open_outages: int
    escalated_outages: int
    failed_deliveries_24h: int
    duplicate_rows_24h: int = 0


@dataclass(frozen=True)
class OrphanCheckSummary:
    """Async cross-entity business-key referential integrity check result (zero DB FKs)."""

    check_key: str
    label: str
    source_entity_key: str
    target_entity_key: str
    orphan_count: int
    sample_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class OperatorAuditEntry:
    """Immutable audit trail record capturing operator replays, reprocesses, and admin actions."""

    id: str
    actor_subject: str
    action: str
    resource_type: str
    resource_id: str
    reason: str
    metadata: Mapping[str, str] = field(default_factory=lambda: _EMPTY_METADATA)
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("OperatorAuditEntry.id must be non-empty")
        if not self.actor_subject.strip():
            raise ValueError("OperatorAuditEntry.actor_subject must be non-empty")
        if not self.action.strip():
            raise ValueError("OperatorAuditEntry.action must be non-empty")
        if not self.resource_type.strip():
            raise ValueError("OperatorAuditEntry.resource_type must be non-empty")
        if not self.resource_id.strip():
            raise ValueError("OperatorAuditEntry.resource_id must be non-empty")
        if not self.reason.strip():
            raise ValueError("OperatorAuditEntry.reason must be non-empty")
        if self.created_at_utc.tzinfo is None or self.created_at_utc.utcoffset() is None:
            raise ValueError("OperatorAuditEntry.created_at_utc must be timezone-aware UTC")
        object.__setattr__(self, "created_at_utc", self.created_at_utc.astimezone(UTC))
        frozen_meta: dict[str, str] = {}
        for k, v in self.metadata.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise ValueError("OperatorAuditEntry.metadata keys and values must be strings")
            frozen_meta[k] = v
        object.__setattr__(self, "metadata", MappingProxyType(frozen_meta))

    @classmethod
    def create(
        cls,
        *,
        actor_subject: str,
        action: str,
        resource_type: str,
        resource_id: str,
        reason: str,
        metadata: Mapping[str, str] | None = None,
        created_at_utc: datetime | None = None,
    ) -> OperatorAuditEntry:
        return cls(
            id=generate_id(IdPrefix.AUDIT_LOG),
            actor_subject=actor_subject.strip(),
            action=action.strip(),
            resource_type=resource_type.strip(),
            resource_id=resource_id.strip(),
            reason=reason.strip(),
            metadata=MappingProxyType(dict(metadata)) if metadata else _EMPTY_METADATA,
            created_at_utc=created_at_utc or datetime.now(UTC),
        )
