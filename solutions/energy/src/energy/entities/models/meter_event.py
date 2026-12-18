"""Canonical IEC 61968-9 EndDeviceEvent (MeterEvent) and feeder-grouped escalation domain models."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from energy.entities.models.enums import (
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import (
    DomainError,
    ReadOnlyJsonValue,
    Result,
    ValidationError,
    freeze_json_mapping,
    generate_id,
    require_aware_utc,
)


def _strip_optional(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _freeze_optional_details(
    details: Mapping[str, ReadOnlyJsonValue] | None,
) -> Mapping[str, ReadOnlyJsonValue] | None:
    if details is None:
        return None
    if isinstance(details, Mapping):
        return freeze_json_mapping(details)
    return details


@dataclass(frozen=True)
class InboundMeterEvent:
    """Inbound smart-meter event telemetry (Last-Gasp outage, tamper, power quality, hardware, comm)."""

    external_event_id: str
    meter_serial: str
    hes_vendor: str
    detected_at_utc: datetime
    event_category: MeterEventCategory
    severity: MeterEventSeverity
    event_type_code: str | None = None
    service_point_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None
    details_json: Mapping[str, ReadOnlyJsonValue] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "details_json", _freeze_optional_details(self.details_json))


@dataclass(frozen=True)
class MeterEvent:
    """Authoritative IEC 61968-9 smart-meter event lifecycle record persisted in PostgreSQL."""

    id: str
    external_event_id: str
    meter_serial: str
    hes_vendor: str
    event_category: MeterEventCategory
    severity: MeterEventSeverity
    status: MeterEventStatus
    detected_at_utc: datetime
    event_type_code: str | None = None
    service_point_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None
    details_json: Mapping[str, ReadOnlyJsonValue] | None = None
    escalation_group_workflow_id: str | None = None
    escalation_lease_expires_at_utc: datetime | None = None
    escalated_at_utc: datetime | None = None
    resolved_at_utc: datetime | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "details_json", _freeze_optional_details(self.details_json))

    def validate(self) -> DomainError | None:
        """Validate canonical invariants on an existing MeterEvent instance (single source of truth)."""
        if (
            not self.id.strip()
            or not self.external_event_id.strip()
            or not self.meter_serial.strip()
            or not self.hes_vendor.strip()
        ):
            return ValidationError(
                code="INVALID_METER_EVENT",
                message="MeterEvent id, external_event_id, meter_serial, and hes_vendor must be non-empty.",
                remediation_hint="Provide non-blank event identifiers before persisting MeterEvent.",
            )
        if self.details_json is not None and not isinstance(self.details_json, Mapping):
            return ValidationError(
                code="INVALID_METER_EVENT_DETAILS",
                message="details_json must be a JSON object mapping when provided.",
                remediation_hint="Pass a mapping or None for details_json.",
            )
        for name, ts in (
            ("detected_at_utc", self.detected_at_utc),
            ("escalation_lease_expires_at_utc", self.escalation_lease_expires_at_utc),
            ("escalated_at_utc", self.escalated_at_utc),
            ("resolved_at_utc", self.resolved_at_utc),
        ):
            if ts is not None:
                ts_err = require_aware_utc(ts, field_name=name)
                if ts_err is not None:
                    return ts_err

        det_utc = self.detected_at_utc.astimezone(UTC)
        esc_utc = (
            self.escalated_at_utc.astimezone(UTC) if self.escalated_at_utc is not None else None
        )
        if esc_utc is not None and esc_utc < det_utc:
            return ValidationError(
                code="INVALID_ESCALATE_TIMESTAMP",
                message="escalated_at_utc cannot precede detected_at_utc.",
                remediation_hint="Verify escalation clock synchronization.",
            )
        res_utc = self.resolved_at_utc.astimezone(UTC) if self.resolved_at_utc is not None else None
        clean_wf = _strip_optional(self.escalation_group_workflow_id)
        if self.status is MeterEventStatus.ESCALATING:
            if not clean_wf or self.escalation_lease_expires_at_utc is None or esc_utc is not None:
                return ValidationError(
                    code="INVALID_METER_EVENT_STATE",
                    message=(
                        "ESCALATING meter event requires escalation_group_workflow_id and "
                        "escalation_lease_expires_at_utc without escalated_at_utc."
                    ),
                    remediation_hint="Use claim_overdue_open_events() to lease events.",
                )
        elif self.escalation_lease_expires_at_utc is not None:
            return ValidationError(
                code="INVALID_METER_EVENT_STATE",
                message=f"MeterEvent in status '{self.status.value}' must not set escalation_lease_expires_at_utc.",
                remediation_hint="Clear escalation_lease_expires_at_utc when not ESCALATING.",
            )

        if self.status is MeterEventStatus.OPEN and (clean_wf is not None or esc_utc is not None):
            return ValidationError(
                code="INVALID_METER_EVENT_STATE",
                message="OPEN meter event must not set escalation_group_workflow_id or escalated_at_utc.",
                remediation_hint="Clear escalation metadata on OPEN events.",
            )
        if self.status is MeterEventStatus.ESCALATED and (clean_wf is None or esc_utc is None):
            return ValidationError(
                code="INVALID_METER_EVENT_STATE",
                message="ESCALATED meter event requires escalation_group_workflow_id and escalated_at_utc.",
                remediation_hint="Confirm escalations via confirm_escalated().",
            )
        if self.status is MeterEventStatus.RESOLVED:
            if res_utc is None:
                return ValidationError(
                    code="INVALID_METER_EVENT_STATE",
                    message="RESOLVED meter event requires resolved_at_utc.",
                    remediation_hint="Provide resolved_at_utc for RESOLVED meter events.",
                )
            if res_utc < det_utc:
                return ValidationError(
                    code="INVALID_RESOLVE_TIMESTAMP",
                    message="resolved_at_utc cannot precede detected_at_utc.",
                    remediation_hint="Verify HES clock synchronization.",
                )
            if (clean_wf is None) != (esc_utc is None):
                return ValidationError(
                    code="INVALID_METER_EVENT_STATE",
                    message=(
                        "RESOLVED meter event must either set both escalation_group_workflow_id "
                        "and escalated_at_utc, or leave both unset."
                    ),
                    remediation_hint="Clear escalation_group_workflow_id when escalated_at_utc is None.",
                )
        elif res_utc is not None:
            return ValidationError(
                code="INVALID_METER_EVENT_STATE",
                message=f"MeterEvent in status '{self.status.value}' must not set resolved_at_utc.",
                remediation_hint="Use mark_resolved() to transition to RESOLVED.",
            )
        return None

    @classmethod
    def create(
        cls,
        *,
        external_event_id: str,
        meter_serial: str,
        hes_vendor: str,
        event_category: MeterEventCategory,
        severity: MeterEventSeverity,
        detected_at_utc: datetime,
        status: MeterEventStatus = MeterEventStatus.OPEN,
        event_type_code: str | None = None,
        service_point_id: str | None = None,
        transformer_id: str | None = None,
        feeder_id: str | None = None,
        details_json: Mapping[str, ReadOnlyJsonValue] | None = None,
        escalation_group_workflow_id: str | None = None,
        escalation_lease_expires_at_utc: datetime | None = None,
        escalated_at_utc: datetime | None = None,
        resolved_at_utc: datetime | None = None,
        event_id: str | None = None,
    ) -> Result[MeterEvent, DomainError]:
        """Validate invariants and construct an immutable canonical MeterEvent."""
        if event_id is not None and not event_id.strip():
            return Result.fail(
                ValidationError(
                    code="INVALID_METER_EVENT",
                    message="event_id must be non-empty when explicitly provided.",
                    remediation_hint="Omit event_id to auto-generate an ig_mev_* ID or pass a non-blank ID.",
                )
            )
        resolved_id = (
            event_id.strip() if event_id is not None else generate_id(EnergyIdPrefix.METER_EVENT)
        )
        candidate = cls(
            id=resolved_id,
            external_event_id=external_event_id.strip(),
            meter_serial=meter_serial.strip(),
            hes_vendor=hes_vendor.strip().lower(),
            event_category=event_category,
            severity=severity,
            status=status,
            detected_at_utc=detected_at_utc,
            event_type_code=_strip_optional(event_type_code),
            service_point_id=_strip_optional(service_point_id),
            transformer_id=_strip_optional(transformer_id),
            feeder_id=_strip_optional(feeder_id),
            details_json=details_json,
            escalation_group_workflow_id=_strip_optional(escalation_group_workflow_id),
            escalation_lease_expires_at_utc=escalation_lease_expires_at_utc,
            escalated_at_utc=escalated_at_utc,
            resolved_at_utc=resolved_at_utc,
        )
        err = candidate.validate()
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            cls(
                id=candidate.id,
                external_event_id=candidate.external_event_id,
                meter_serial=candidate.meter_serial,
                hes_vendor=candidate.hes_vendor,
                event_category=candidate.event_category,
                severity=candidate.severity,
                status=candidate.status,
                detected_at_utc=candidate.detected_at_utc.astimezone(UTC),
                event_type_code=candidate.event_type_code,
                service_point_id=candidate.service_point_id,
                transformer_id=candidate.transformer_id,
                feeder_id=candidate.feeder_id,
                details_json=candidate.details_json,
                escalation_group_workflow_id=candidate.escalation_group_workflow_id,
                escalation_lease_expires_at_utc=(
                    candidate.escalation_lease_expires_at_utc.astimezone(UTC)
                    if candidate.escalation_lease_expires_at_utc is not None
                    else None
                ),
                escalated_at_utc=(
                    candidate.escalated_at_utc.astimezone(UTC)
                    if candidate.escalated_at_utc is not None
                    else None
                ),
                resolved_at_utc=(
                    candidate.resolved_at_utc.astimezone(UTC)
                    if candidate.resolved_at_utc is not None
                    else None
                ),
            )
        )

    @classmethod
    def from_inbound(
        cls,
        event: InboundMeterEvent,
        *,
        event_id: str | None = None,
    ) -> Result[MeterEvent, DomainError]:
        """Validate and create a new OPEN canonical MeterEvent from an inbound telemetry event."""
        return cls.create(
            external_event_id=event.external_event_id,
            meter_serial=event.meter_serial,
            hes_vendor=event.hes_vendor,
            event_category=event.event_category,
            severity=event.severity,
            detected_at_utc=event.detected_at_utc,
            status=MeterEventStatus.OPEN,
            event_type_code=event.event_type_code,
            service_point_id=event.service_point_id,
            transformer_id=event.transformer_id,
            feeder_id=event.feeder_id,
            details_json=event.details_json,
            event_id=event_id,
        )


@dataclass(frozen=True)
class FeederEventGroup:
    """Aggregated meter event group escalated by feeder/transformer (1 workflow per group)."""

    feeder_id: str
    event_ids: tuple[str, ...]

    @classmethod
    def create(
        cls,
        *,
        feeder_id: str,
        event_ids: tuple[str, ...],
    ) -> Result[FeederEventGroup, DomainError]:
        clean_feeder = feeder_id.strip()
        clean_ids = tuple(dict.fromkeys(eid.strip() for eid in event_ids if eid and eid.strip()))
        if not clean_feeder:
            return Result.fail(
                ValidationError(
                    code="INVALID_FEEDER_GROUP",
                    message="feeder_id must be non-empty.",
                    remediation_hint="Provide a feeder or transformer identifier.",
                )
            )
        if not clean_ids:
            return Result.fail(
                ValidationError(
                    code="INVALID_FEEDER_GROUP",
                    message="event_ids must contain at least one meter event ID.",
                    remediation_hint="Pass one or more persisted meter event IDs.",
                )
            )
        return Result.ok(cls(feeder_id=clean_feeder, event_ids=clean_ids))

    @property
    def affected_count(self) -> int:
        return len(self.event_ids)
