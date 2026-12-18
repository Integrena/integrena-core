"""Pure PII masking helpers and explicit canonical row serializers for Data Explorer."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

from energy.api.application.data_explorer.dtos import DataRecordFieldDto, DataRecordRowDto
from energy.entities.models import (
    Consumer,
    DeviceCommand,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from http_api import PiiVisibilityMode
from seedwork import JsonValue, unfreeze_json_mapping


def mask_name(value: str) -> str:
    """Mask personal name preserving only the leading character of each word."""
    parts = [p for p in value.strip().split() if p]
    if not parts:
        return "***"
    return " ".join(f"{part[0]}***" for part in parts)


def mask_email(value: str | None) -> str | None:
    """Mask email local-part while preserving domain visibility for operators."""
    if value is None or "@" not in value:
        return None if value is None else "***"
    local, domain = value.split("@", 1)
    prefix = local[:2] if len(local) >= 2 else local[:1]
    return f"{prefix}***@{domain}"


def mask_phone(value: str | None) -> str | None:
    """Mask phone number preserving only the trailing 4 digits."""
    if value is None:
        return None
    digits = "".join(ch for ch in value if ch.isdigit())
    suffix = digits[-4:] if len(digits) >= 4 else "***"
    return f"***-***-{suffix}"


def mask_address(value: str | None) -> str | None:
    """Mask street number while retaining street name context."""
    if value is None:
        return None
    parts = value.strip().split()
    if len(parts) <= 1:
        return "***"
    return f"*** {' '.join(parts[1:])}"


def to_json_scalar(val: object) -> JsonValue:
    """Convert Python/Arrow scalar values into deterministic JSON-compatible scalars."""
    if val is None or isinstance(val, (str, int, float, bool)):
        return val
    if isinstance(val, datetime):
        return (
            val.astimezone(UTC) if val.tzinfo is not None else val.replace(tzinfo=UTC)
        ).isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, Decimal):
        return float(val)
    return str(val)


def _row(*pairs: tuple[str, JsonValue]) -> DataRecordRowDto:
    return DataRecordRowDto(fields=tuple(DataRecordFieldDto(key=k, value=v) for k, v in pairs))


def serialize_consumer(item: Consumer, visibility_mode: PiiVisibilityMode) -> DataRecordRowDto:
    unmasked = visibility_mode is PiiVisibilityMode.UNMASKED
    return _row(
        ("id", item.id),
        ("account_number", item.account_number),
        ("full_name", item.full_name if unmasked else mask_name(item.full_name)),
        ("consumer_type", item.consumer_type.value),
        ("email", item.email if unmasked else mask_email(item.email)),
        ("phone", item.phone if unmasked else mask_phone(item.phone)),
        ("billing_cycle", item.billing_cycle),
        ("lifecycle_status", item.lifecycle_status.value),
        (
            "effective_from_utc",
            item.effective_from_utc.isoformat() if item.effective_from_utc else None,
        ),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def serialize_premise(item: Premise, visibility_mode: PiiVisibilityMode) -> DataRecordRowDto:
    unmasked = visibility_mode is PiiVisibilityMode.UNMASKED
    return _row(
        ("id", item.id),
        ("premise_code", item.premise_code),
        ("street_address", item.street_address if unmasked else mask_address(item.street_address)),
        ("city", item.city),
        ("state_region", item.state_region),
        ("postal_code", item.postal_code),
        ("country_code", item.country_code),
        ("premise_type", item.premise_type.value if item.premise_type else None),
        ("latitude", float(item.latitude) if (unmasked and item.latitude is not None) else None),
        ("longitude", float(item.longitude) if (unmasked and item.longitude is not None) else None),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def serialize_service_point(
    item: ServicePoint, _visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED
) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("service_point_code", item.service_point_code),
        ("premise_code", item.premise_code),
        ("account_number", item.account_number),
        ("commodity_type", item.commodity_type.value),
        ("voltage_level", item.voltage_level),
        ("service_class", item.service_class),
        ("lifecycle_status", item.lifecycle_status.value),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def serialize_meter_asset(
    item: MeterAsset, _visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED
) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("meter_serial", item.meter_serial),
        ("service_point_code", item.service_point_code),
        ("manufacturer", item.manufacturer),
        ("model_code", item.model_code),
        ("iana_timezone", item.iana_timezone),
        ("multiplier", float(item.multiplier)),
        ("register_digits", item.register_digits),
        ("is_solar_bidirectional", item.is_solar_bidirectional),
        ("lifecycle_status", item.lifecycle_status.value),
        ("effective_from_utc", item.effective_from_utc.isoformat()),
        (
            "effective_to_utc",
            item.effective_to_utc.isoformat() if item.effective_to_utc else None,
        ),
        ("is_current", item.is_current),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
    )


def serialize_hes_binding(
    item: MeterHesBinding, _visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED
) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("meter_serial", item.meter_serial),
        ("hes_vendor", item.hes_vendor),
        ("hes_endpoint_key", item.hes_endpoint_key),
        ("hes_device_id", item.hes_device_id),
        ("protocol", item.protocol.value),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def serialize_grid_topology(
    item: GridTopology, _visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED
) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("service_point_code", item.service_point_code),
        ("substation_id", item.substation_id),
        ("feeder_id", item.feeder_id),
        ("transformer_id", item.transformer_id),
        (
            "phase_configuration",
            item.phase_configuration.value if item.phase_configuration else None,
        ),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def serialize_service_order(
    item: ServiceOrder, _visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED
) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("external_order_id", item.external_order_id),
        ("order_type", item.order_type.value),
        ("service_point_id", item.service_point_id),
        ("meter_serial", item.meter_serial),
        ("premise_id", item.premise_id),
        ("status", item.status.value),
        ("correlation_id", item.correlation_id),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("requested_at_utc", item.requested_at_utc.isoformat()),
        ("updated_at_utc", item.updated_at_utc.isoformat()),
        ("completed_at_utc", item.completed_at_utc.isoformat() if item.completed_at_utc else None),
    )


def serialize_work_order(
    item: WorkOrder, _visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED
) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("external_work_order_id", item.external_work_order_id),
        ("work_type", item.work_type),
        ("service_point_id", item.service_point_id),
        ("meter_serial", item.meter_serial),
        ("premise_id", item.premise_id),
        ("priority", int(item.priority)),
        ("assigned_crew", item.assigned_crew),
        ("status", item.status.value),
        ("correlation_id", item.correlation_id),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("created_at_utc", item.created_at_utc.isoformat()),
        ("updated_at_utc", item.updated_at_utc.isoformat()),
        ("completed_at_utc", item.completed_at_utc.isoformat() if item.completed_at_utc else None),
    )


def serialize_meter_event(
    item: MeterEvent, _visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED
) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("external_event_id", item.external_event_id),
        ("meter_serial", item.meter_serial),
        ("event_category", item.event_category.value),
        ("event_type_code", item.event_type_code),
        ("hes_vendor", item.hes_vendor),
        ("severity", item.severity.value),
        ("status", item.status.value),
        ("feeder_id", item.feeder_id),
        ("transformer_id", item.transformer_id),
        ("service_point_id", item.service_point_id),
        (
            "details_json",
            unfreeze_json_mapping(item.details_json) if item.details_json is not None else None,
        ),
        ("detected_at_utc", item.detected_at_utc.isoformat()),
        ("escalated_at_utc", item.escalated_at_utc.isoformat() if item.escalated_at_utc else None),
        ("resolved_at_utc", item.resolved_at_utc.isoformat() if item.resolved_at_utc else None),
        ("escalation_group_workflow_id", item.escalation_group_workflow_id),
    )


def serialize_device_command(
    item: DeviceCommand, visibility_mode: PiiVisibilityMode
) -> DataRecordRowDto:
    unmasked = visibility_mode is PiiVisibilityMode.UNMASKED
    return _row(
        ("id", item.id),
        ("batch_id", item.batch_id),
        ("external_command_id", item.external_command_id),
        ("meter_serial", item.meter_serial),
        ("service_point_code", item.service_point_code),
        ("account_number", item.account_number if unmasked else None),
        ("hes_vendor", item.hes_vendor),
        ("hes_connection_id", item.hes_connection_id),
        ("hes_transport", item.hes_transport.value if item.hes_transport else None),
        ("hes_device_id", item.hes_device_id),
        ("hes_command_id", item.hes_command_id),
        ("hes_dispatch_mode", item.hes_dispatch_mode.value if item.hes_dispatch_mode else None),
        ("status", item.status.value),
        (
            "outcome_reason_code",
            item.outcome_reason_code.value if item.outcome_reason_code else None,
        ),
        ("outcome_detail", item.outcome_detail),
        ("rule_evaluation_json", item.rule_evaluation_json if unmasked else None),
        ("late_callback_json", item.late_callback_json if unmasked else None),
        ("hes_delivery_ledger_id", item.hes_delivery_ledger_id),
        ("mdm_callback_delivery_id", item.mdm_callback_delivery_id),
        (
            "dispatched_at_utc",
            item.dispatched_at_utc.isoformat() if item.dispatched_at_utc else None,
        ),
        ("expires_at_utc", item.expires_at_utc.isoformat()),
        (
            "completed_at_utc",
            item.completed_at_utc.isoformat() if item.completed_at_utc else None,
        ),
    )
