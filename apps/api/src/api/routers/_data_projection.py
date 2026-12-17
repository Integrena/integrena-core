"""Shared HTTP response models and PII visibility helpers for schema-driven record endpoints."""

from __future__ import annotations

from datetime import datetime

import structlog
from fastapi import Request
from pydantic import BaseModel

from api.application import (
    NON_PII_LINEAGE_PAYLOAD_ENTITIES,
    CanonicalEntitySpec,
    DataEntityRecordDetailDto,
    ListDataEntityRecordsResultDto,
)
from api.auth import extract_bearer_token, get_api_runtime
from api.ports import AuthenticatedOperator, PiiVisibilityMode
from api.routers.errors import raise_http_for_domain_error
from audit import RawEventAudit
from authz import PlatformCapability
from delivery_ledger import DeliveryLedgerEntry
from seedwork import AuthorizationError, JsonDict, TransientError
from strace import TraceStatus

logger = structlog.get_logger(__name__)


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


class RecordLineageBatchResponse(BaseModel):
    id: str
    hes_vendor: str
    bronze_uri: str
    bronze_sha256: str
    silver_uri: str | None = None
    status: str
    raw_row_count: int
    valid_row_count: int
    quarantined_row_count: int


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


class RecordLineageResponse(BaseModel):
    meter_serial: str | None = None
    service_point_code: str | None = None
    account_number: str | None = None
    premise_code: str | None = None
    hes_vendor: str | None = None
    hes_endpoint_key: str | None = None
    hes_device_id: str | None = None
    substation_id: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
    workflow_id: str | None = None
    raw_event: RecordRawEventLineageResponse | None = None
    batches: list[RecordLineageBatchResponse]
    deliveries: list[RecordLineageDeliveryResponse]
    gem_entries: list[RecordLineageGemResponse]
    traces: list[RecordLineageTraceResponse]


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


class EntityRecordDetailResponse(BaseModel):
    entity_key: str
    record_id: str
    pii_masked: bool
    columns: list[EntityColumnSchemaResponse]
    data: JsonDict
    lineage: RecordLineageResponse


def serialize_columns(spec: CanonicalEntitySpec) -> list[EntityColumnSchemaResponse]:
    """Convert canonical column specs into schema-driven HTTP column descriptors."""
    return [
        EntityColumnSchemaResponse(
            key=col.key,
            label=col.label,
            data_type=col.data_type.value,
            primary=col.primary,
            pii=col.pii,
            filterable=col.filterable,
            sortable=col.sortable,
            hidden_by_default=col.hidden_by_default,
        )
        for col in spec.columns
    ]


async def resolve_resource_pii_visibility_mode(
    request: Request,
    *,
    operator: AuthenticatedOperator,
    resource_type: str,
    resource_id: str | None = None,
) -> PiiVisibilityMode:
    """Resolve PII unmask entitlement for any resource fail-closed against Local PDP runtime."""
    runtime = get_api_runtime(request)
    if runtime.authz_runtime is None:
        logger.error("pii_viewer_authz_runtime_unconfigured", resource_type=resource_type)
        raise_http_for_domain_error(
            TransientError(
                code="AUTHZ_UNAVAILABLE",
                message="Local PDP authorization runtime is unavailable.",
                remediation_hint="Configure AuthzRuntimePort before serving PII-protected payloads.",
            )
        )
    token = extract_bearer_token(request.headers.get("authorization"))
    if not token:
        return PiiVisibilityMode.MASKED
    res = await runtime.authz_runtime.authorize_request(
        bearer_token=token,
        required_capability=PlatformCapability.PII_VIEWER,
        resource_type=resource_type,
        resource_id=resource_id,
        org_unit_id=operator.org_unit_id,
        client_ip=operator.client_ip,
    )
    if res.is_ok:
        return PiiVisibilityMode.UNMASKED
    err = res.unwrap_err()
    if isinstance(err, AuthorizationError):
        return PiiVisibilityMode.MASKED
    # Fail closed with 503/5xx on PDP runtime outages rather than silently masking.
    raise_http_for_domain_error(err)


async def resolve_pii_visibility_mode(
    request: Request,
    *,
    operator: AuthenticatedOperator,
    spec: CanonicalEntitySpec | None,
    record_id: str | None = None,
) -> PiiVisibilityMode:
    """Resolve PII unmask entitlement fail-closed against Local PDP runtime."""
    if spec is None or not spec.pii_protected:
        return PiiVisibilityMode.MASKED
    return await resolve_resource_pii_visibility_mode(
        request,
        operator=operator,
        resource_type=f"data:{spec.entity_key.value}",
        resource_id=record_id,
    )


def build_entity_records_response(dto: ListDataEntityRecordsResultDto) -> EntityRecordsResponse:
    """Map an SSOT records page DTO to its wire response model."""
    return EntityRecordsResponse(
        entity_key=dto.spec.entity_key.value,
        label=dto.spec.label,
        total_count=dto.total_count,
        limit=dto.limit,
        offset=dto.offset,
        pii_masked=dto.pii_masked,
        columns=serialize_columns(dto.spec),
        rows=[row.to_dict() for row in dto.rows],
    )


def build_entity_record_detail_response(
    dto: DataEntityRecordDetailDto,
) -> EntityRecordDetailResponse:
    """Map an SSOT single-record + lineage DTO to its wire response model."""
    lin = dto.lineage
    lineage_payload_visibility = (
        PiiVisibilityMode.UNMASKED
        if (
            not dto.pii_masked
            and (dto.spec.pii_protected or dto.spec.entity_key in NON_PII_LINEAGE_PAYLOAD_ENTITIES)
        )
        else PiiVisibilityMode.MASKED
    )
    return EntityRecordDetailResponse(
        entity_key=dto.spec.entity_key.value,
        record_id=dto.record_id,
        pii_masked=dto.pii_masked,
        columns=serialize_columns(dto.spec),
        data=dto.data.to_dict(),
        lineage=RecordLineageResponse(
            meter_serial=(
                lin.meter_asset.meter_serial
                if lin.meter_asset is not None
                else (
                    lin.device_command.meter_serial
                    if lin.device_command is not None
                    else (
                        lin.meter_event.meter_serial
                        if lin.meter_event is not None
                        else (lin.hes_binding.meter_serial if lin.hes_binding is not None else None)
                    )
                )
            ),
            service_point_code=(
                lin.service_point.service_point_code
                if lin.service_point is not None
                else (
                    lin.meter_asset.service_point_code
                    if lin.meter_asset is not None and lin.meter_asset.service_point_code
                    else (
                        lin.device_command.service_point_code
                        if lin.device_command is not None and lin.device_command.service_point_code
                        else (
                            lin.meter_event.service_point_id
                            if lin.meter_event is not None
                            else None
                        )
                    )
                )
            ),
            account_number=(
                lin.consumer.account_number
                if lin.consumer is not None
                else (
                    lin.service_point.account_number
                    if lin.service_point is not None and lin.service_point.account_number
                    else (
                        None
                        if dto.pii_masked
                        else (
                            lin.device_command.account_number
                            if lin.device_command is not None
                            else None
                        )
                    )
                )
            ),
            premise_code=(
                lin.premise.premise_code
                if lin.premise is not None
                else (lin.service_point.premise_code if lin.service_point is not None else None)
            ),
            hes_vendor=(
                lin.hes_binding.hes_vendor
                if lin.hes_binding is not None
                else (
                    lin.device_command.hes_vendor
                    if lin.device_command is not None and lin.device_command.hes_vendor
                    else (lin.meter_event.hes_vendor if lin.meter_event is not None else None)
                )
            ),
            hes_endpoint_key=(
                lin.hes_binding.hes_endpoint_key if lin.hes_binding is not None else None
            ),
            hes_device_id=(
                lin.hes_binding.hes_device_id
                if lin.hes_binding is not None
                else (lin.device_command.hes_device_id if lin.device_command is not None else None)
            ),
            substation_id=(
                lin.grid_topology.substation_id if lin.grid_topology is not None else None
            ),
            feeder_id=(
                lin.grid_topology.feeder_id
                if lin.grid_topology is not None and lin.grid_topology.feeder_id
                else (lin.meter_event.feeder_id if lin.meter_event is not None else None)
            ),
            transformer_id=(
                lin.grid_topology.transformer_id
                if lin.grid_topology is not None and lin.grid_topology.transformer_id
                else (lin.meter_event.transformer_id if lin.meter_event is not None else None)
            ),
            workflow_id=lin.workflow_id,
            raw_event=(
                serialize_raw_event_lineage(
                    lin.raw_event,
                    visibility_mode=lineage_payload_visibility,
                )
                if lin.raw_event is not None
                else None
            ),
            batches=[
                RecordLineageBatchResponse(
                    id=b.id,
                    hes_vendor=b.hes_vendor,
                    bronze_uri=b.bronze_uri,
                    bronze_sha256=b.bronze_sha256,
                    silver_uri=b.silver_uri,
                    status=b.status.value,
                    raw_row_count=b.raw_row_count,
                    valid_row_count=b.valid_row_count,
                    quarantined_row_count=b.quarantined_row_count,
                )
                for b in lin.batches
            ],
            deliveries=[
                serialize_delivery_lineage(
                    d,
                    visibility_mode=lineage_payload_visibility,
                )
                for d in lin.deliveries
            ],
            gem_entries=[
                RecordLineageGemResponse(
                    external_system=g.external_system,
                    external_id=g.external_id,
                    entity_type=g.entity_type,
                )
                for g in lin.gem_entries
            ],
            traces=[
                RecordLineageTraceResponse(
                    trace_id=t.trace_id,
                    parent_trace_id=t.parent_trace_id,
                    original_trace_id=t.original_trace_id,
                    correlation_id=t.correlation_id,
                    status=(t.status.value if isinstance(t.status, TraceStatus) else str(t.status)),
                    primary_layer=t.primary_layer,
                    replay_count=t.replay_count,
                    created_at=(
                        t.created_at.isoformat()
                        if isinstance(t.created_at, datetime)
                        else t.created_at
                    ),
                )
                for t in lin.traces
            ],
        ),
    )
