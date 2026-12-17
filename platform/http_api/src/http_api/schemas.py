"""Generic Layer-1 Pydantic wire schemas and lineage serializers shared by API and plugins."""

from __future__ import annotations

from pydantic import BaseModel

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from http_api.ports import PiiVisibilityMode
from seedwork import JsonDict


class EntityColumnSchemaResponse(BaseModel):
    key: str
    label: str
    data_type: str
    primary: bool = False
    pii: bool = False
    filterable: bool = True
    sortable: bool = True
    hidden_by_default: bool = False


class EntityRecordsResponse(BaseModel):
    entity_key: str
    label: str
    total_count: int
    limit: int
    offset: int
    pii_masked: bool
    columns: list[EntityColumnSchemaResponse]
    rows: list[JsonDict]


class RecordLineageDeliveryResponse(BaseModel):
    id: str
    idempotency_key: str
    target_system: str
    transport: str
    source_ref_type: str
    source_ref_id: str
    correlation_id: str | None = None
    status: str
    attempt_count: int = 1
    record_count: int = 0
    payload_sha256: str = ""
    external_ack_id: str | None = None
    http_status_code: int | None = None
    error_code: str | None = None
    error_detail: str | None = None
    outbound_payload_uri: str | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    created_at_utc: str | None = None
    delivered_at_utc: str | None = None


class RecordLineageGemResponse(BaseModel):
    external_system: str
    external_id: str
    entity_type: str


class RecordLineageTraceResponse(BaseModel):
    trace_id: str
    parent_trace_id: str | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None
    status: str
    primary_layer: str
    replay_count: int
    created_at: str | None = None


class RecordRawEventLineageResponse(BaseModel):
    id: str
    source_system: str
    event_type: str
    status: str
    correlation_id: str | None = None
    http_status_code: int | None = None
    payload_sha256: str
    payload_bytes: int
    bronze_uri: str | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    received_at_utc: str
    processed_at_utc: str | None = None


def serialize_raw_event_lineage(
    raw_event: RawEventAudit,
    *,
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
) -> RecordRawEventLineageResponse:
    """Serialize one RawEventAudit domain object to its wire DTO (fail-closed masked by default)."""
    redact_payloads = visibility_mode is not PiiVisibilityMode.UNMASKED
    return RecordRawEventLineageResponse(
        id=raw_event.id,
        source_system=raw_event.source_system,
        event_type=raw_event.event_type,
        status=raw_event.status.value,
        correlation_id=raw_event.correlation_id,
        http_status_code=raw_event.http_status_code,
        payload_sha256=raw_event.payload_sha256,
        payload_bytes=raw_event.payload_bytes,
        bronze_uri=raw_event.bronze_uri,
        request_payload_json=None if redact_payloads else raw_event.request_payload_json,
        response_payload_json=None if redact_payloads else raw_event.response_payload_json,
        received_at_utc=raw_event.received_at_utc.isoformat(),
        processed_at_utc=(
            raw_event.processed_at_utc.isoformat()
            if raw_event.processed_at_utc is not None
            else None
        ),
    )


def serialize_delivery_lineage(
    delivery: DeliveryLedgerEntry,
    *,
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
) -> RecordLineageDeliveryResponse:
    """Serialize one DeliveryLedgerEntry to its wire DTO (fail-closed masked by default)."""
    redact_payloads = visibility_mode is not PiiVisibilityMode.UNMASKED
    return RecordLineageDeliveryResponse(
        id=delivery.id,
        idempotency_key=delivery.idempotency_key,
        target_system=delivery.target_system,
        transport=delivery.transport.value,
        source_ref_type=delivery.source_ref_type,
        source_ref_id=delivery.source_ref_id,
        correlation_id=delivery.correlation_id,
        status=delivery.status.value,
        attempt_count=delivery.attempt_count,
        record_count=delivery.record_count,
        payload_sha256=delivery.payload_sha256,
        external_ack_id=delivery.external_ack_id,
        http_status_code=delivery.http_status_code,
        error_code=delivery.error_code,
        error_detail=delivery.error_detail,
        outbound_payload_uri=delivery.outbound_payload_uri,
        request_payload_json=None if redact_payloads else delivery.request_payload_json,
        response_payload_json=None if redact_payloads else delivery.response_payload_json,
        created_at_utc=delivery.created_at_utc.isoformat(),
        delivered_at_utc=(
            delivery.delivered_at_utc.isoformat() if delivery.delivered_at_utc is not None else None
        ),
    )
