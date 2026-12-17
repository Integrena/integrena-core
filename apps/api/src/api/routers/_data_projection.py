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
from api.ports import AuthenticatedOperator, PiiVisibilityMode
from http_api import (
    EntityColumnSchemaResponse,
    EntityRecordsResponse,
    RecordLineageDeliveryResponse,
    RecordLineageGemResponse,
    RecordLineageTraceResponse,
    RecordRawEventLineageResponse,
    resolve_resource_pii_visibility_mode,
    serialize_delivery_lineage,
    serialize_raw_event_lineage,
)
from seedwork import JsonDict
from strace import TraceStatus

logger = structlog.get_logger(__name__)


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
