"""Customer Support Data Explorer & 4-Stage Record Pipeline Inspection HTTP endpoints."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field

from api.application import (
    ExplorerEntityType,
    ExplorerRecordSummaryDto,
    GetRecordDetailQuery,
    GetRecordDetailUseCase,
    ListRecordsQuery,
    ListRecordsUseCase,
    RecordDetailDto,
    RecordStageCardDto,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import raise_http_for_domain_error, require_ops_store
from authz import UtilityCapability
from canonical import BatchManifest, DeliveryLedgerEntry, GlobalEntityMapEntry
from seedwork import JsonDict
from strace import TraceLineageItemDTO

router = APIRouter(prefix="/api/v1/records", tags=["records"])


class ExplorerRecordSummaryResponse(BaseModel):
    entity_type: str
    record_id: str
    primary_key: str
    secondary_key: str | None = None
    status: str
    source_system: str | None = None
    correlation_id: str | None = None
    updated_at_utc: datetime | None = None
    summary: str
    attributes: JsonDict = Field(default_factory=dict)


class RecordsListResponse(BaseModel):
    entity_type: str
    items: list[ExplorerRecordSummaryResponse]
    total_count: int


class RecordStageCardResponse(BaseModel):
    stage_id: str
    stage_number: int
    label: str
    status: str
    summary: str
    timestamp_utc: datetime | None = None
    replay_stage: str | None = None
    replay_target_type: str | None = None
    replay_target_id: str | None = None
    replayable: bool = False
    detail: JsonDict = Field(default_factory=dict)


class GemCrosswalkResponse(BaseModel):
    id: str
    entity_type: str
    canonical_id: str
    external_system: str
    external_id: str
    last_synced_at_utc: datetime | None = None


class LinkedDeliveryResponse(BaseModel):
    id: str
    target_system: str
    transport: str
    status: str
    attempt_count: int
    http_status_code: int | None = None
    external_ack_id: str | None = None
    error_code: str | None = None
    error_detail: str | None = None
    created_at_utc: datetime
    delivered_at_utc: datetime | None = None


class LinkedBatchResponse(BaseModel):
    id: str
    hes_vendor: str
    status: str
    raw_row_count: int
    valid_row_count: int
    quarantined_row_count: int
    duplicate_row_count: int
    bronze_uri: str
    silver_uri: str | None = None
    quarantine_uri: str | None = None
    received_at_utc: datetime


class LinkedTraceResponse(BaseModel):
    trace_id: str
    layer: str
    component: str
    status: str
    timestamp_utc: datetime
    latency_ms: float | None = None


class RecordDetailResponse(BaseModel):
    entity_type: str
    record_id: str
    display_title: str
    status: str
    correlation_id: str | None = None
    updated_at_utc: datetime | None = None
    normalized_fields: JsonDict
    raw_payload: JsonDict | None = None
    stages: list[RecordStageCardResponse]
    gem_crosswalk: list[GemCrosswalkResponse]
    deliveries: list[LinkedDeliveryResponse]
    batches: list[LinkedBatchResponse]
    traces: list[LinkedTraceResponse]


def _serialize_summary(dto: ExplorerRecordSummaryDto) -> ExplorerRecordSummaryResponse:
    return ExplorerRecordSummaryResponse(
        entity_type=dto.entity_type.value,
        record_id=dto.record_id,
        primary_key=dto.primary_key,
        secondary_key=dto.secondary_key,
        status=dto.status,
        source_system=dto.source_system,
        correlation_id=dto.correlation_id,
        updated_at_utc=dto.updated_at_utc,
        summary=dto.summary,
        attributes=dto.attributes,
    )


def _serialize_stage(stage: RecordStageCardDto) -> RecordStageCardResponse:
    return RecordStageCardResponse(
        stage_id=stage.stage_id,
        stage_number=stage.stage_number,
        label=stage.label,
        status=stage.status.value,
        summary=stage.summary,
        timestamp_utc=stage.timestamp_utc,
        replay_stage=stage.replay_stage.value if stage.replay_stage is not None else None,
        replay_target_type=(
            stage.replay_target_type.value if stage.replay_target_type is not None else None
        ),
        replay_target_id=stage.replay_target_id,
        replayable=stage.replayable,
        detail=stage.detail,
    )


def _serialize_gem(entry: GlobalEntityMapEntry) -> GemCrosswalkResponse:
    return GemCrosswalkResponse(
        id=entry.id,
        entity_type=entry.entity_type.value,
        canonical_id=entry.canonical_id,
        external_system=entry.external_system,
        external_id=entry.external_id,
        last_synced_at_utc=entry.last_synced_at_utc,
    )


def _serialize_delivery(entry: DeliveryLedgerEntry) -> LinkedDeliveryResponse:
    return LinkedDeliveryResponse(
        id=entry.id,
        target_system=entry.target_system,
        transport=entry.transport.value,
        status=entry.status.value,
        attempt_count=entry.attempt_count,
        http_status_code=entry.http_status_code,
        external_ack_id=entry.external_ack_id,
        error_code=entry.error_code,
        error_detail=entry.error_detail,
        created_at_utc=entry.created_at_utc,
        delivered_at_utc=entry.delivered_at_utc,
    )


def _serialize_batch(batch: BatchManifest) -> LinkedBatchResponse:
    return LinkedBatchResponse(
        id=batch.id,
        hes_vendor=batch.hes_vendor,
        status=batch.status.value,
        raw_row_count=batch.raw_row_count,
        valid_row_count=batch.valid_row_count,
        quarantined_row_count=batch.quarantined_row_count,
        duplicate_row_count=batch.duplicate_row_count,
        bronze_uri=batch.bronze_uri,
        silver_uri=batch.silver_uri,
        quarantine_uri=batch.quarantine_uri,
        received_at_utc=batch.received_at_utc,
    )


def _serialize_trace(trace: TraceLineageItemDTO) -> LinkedTraceResponse:
    if isinstance(trace.created_at, datetime):
        ts = trace.created_at
    elif isinstance(trace.created_at, str) and trace.created_at.strip():
        ts = datetime.fromisoformat(trace.created_at.replace("Z", "+00:00"))
    else:
        ts = datetime.now(UTC)
    return LinkedTraceResponse(
        trace_id=trace.trace_id,
        layer=trace.primary_layer,
        component=trace.correlation_id or trace.primary_layer,
        status=str(trace.status),
        timestamp_utc=ts,
        latency_ms=None,
    )


def _serialize_detail(dto: RecordDetailDto) -> RecordDetailResponse:
    return RecordDetailResponse(
        entity_type=dto.entity_type.value,
        record_id=dto.record_id,
        display_title=dto.display_title,
        status=dto.status,
        correlation_id=dto.correlation_id,
        updated_at_utc=dto.updated_at_utc,
        normalized_fields=dto.normalized_fields,
        raw_payload=dto.raw_payload,
        stages=[_serialize_stage(s) for s in dto.stages],
        gem_crosswalk=[_serialize_gem(g) for g in dto.gem_crosswalk],
        deliveries=[_serialize_delivery(d) for d in dto.deliveries],
        batches=[_serialize_batch(b) for b in dto.batches],
        traces=[_serialize_trace(t) for t in dto.traces],
    )


@router.get("", response_model=RecordsListResponse)
async def list_records(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="record")),
    ],
    entity_type: Annotated[ExplorerEntityType, Query()] = ExplorerEntityType.METER_ASSET,
    q: Annotated[str | None, Query(max_length=200)] = None,
    status: Annotated[str | None, Query(max_length=64)] = None,
    hes_vendor: Annotated[str | None, Query(max_length=64)] = None,
    batch_id: Annotated[str | None, Query(max_length=128)] = None,
    obis_code: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> RecordsListResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    res = await ListRecordsUseCase(
        ops_store=ops_store,
        silver_query=runtime.silver_query,
    ).execute(
        ListRecordsQuery(
            entity_type=entity_type,
            query=q,
            status=status,
            hes_vendor=hes_vendor,
            batch_id=batch_id,
            obis_code=obis_code,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return RecordsListResponse(
        entity_type=page.entity_type.value,
        items=[_serialize_summary(item) for item in page.items],
        total_count=page.total_count,
    )


@router.get("/{entity_type}/{record_id}", response_model=RecordDetailResponse)
async def get_record_detail(
    entity_type: ExplorerEntityType,
    record_id: str,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="record")),
    ],
) -> RecordDetailResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    res = await GetRecordDetailUseCase(
        ops_store=ops_store,
        silver_query=runtime.silver_query,
    ).execute(GetRecordDetailQuery(entity_type=entity_type, record_id=record_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _serialize_detail(res.unwrap())
