"""Global <2s Support Search and 4-Stage Meter/Correlation Lineage HTTP endpoint."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel

from authz import PlatformCapability
from energy_api_plugin.application import GlobalLineageSearchQuery, GlobalLineageSearchUseCase
from energy_api_plugin.state import require_energy_ops_store, require_energy_state
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error
from strace import TraceStatus

router = APIRouter(prefix="/api/v1/lineage", tags=["lineage"])


class DiagnosisCardResponse(BaseModel):
    severity: str
    headline: str
    remediation_hint: str


class MeterAssetSummaryResponse(BaseModel):
    id: str
    meter_serial: str
    hes_vendor: str | None = None
    hes_endpoint_key: str | None = None
    service_point_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None
    status: str


class LineageBatchSummaryResponse(BaseModel):
    id: str
    hes_vendor: str
    bronze_uri: str
    bronze_sha256: str
    silver_uri: str | None = None
    status: str
    raw_row_count: int
    valid_row_count: int
    quarantined_row_count: int


class LineageDeliverySummaryResponse(BaseModel):
    id: str
    target_system: str
    transport: str
    status: str
    external_ack_id: str | None = None
    http_status_code: int | None = None
    error_code: str | None = None


class LineageTraceItemResponse(BaseModel):
    trace_id: str
    parent_trace_id: str | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None
    status: str
    primary_layer: str
    replay_count: int
    created_at: str | None = None


class LineageSearchResponse(BaseModel):
    query: str
    diagnosis: DiagnosisCardResponse
    meter_asset: MeterAssetSummaryResponse | None = None
    batches: list[LineageBatchSummaryResponse]
    extraction_job_id: str | None = None
    extraction_job_status: str | None = None
    deliveries: list[LineageDeliverySummaryResponse]
    meter_event_ids: list[str]
    service_order_id: str | None = None
    work_order_id: str | None = None
    traces: list[LineageTraceItemResponse]


@router.get("/search", response_model=LineageSearchResponse)
async def search_lineage(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="lineage")),
    ],
    q: Annotated[str, Query(min_length=1, max_length=256)],
) -> LineageSearchResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    res = await GlobalLineageSearchUseCase(ops_store=ops_store).execute(
        GlobalLineageSearchQuery(query=q)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    meter = dto.meter_asset
    binding = dto.hes_binding
    topo = dto.grid_topology
    return LineageSearchResponse(
        query=dto.query,
        diagnosis=DiagnosisCardResponse(
            severity=dto.diagnosis.severity.value,
            headline=dto.diagnosis.headline,
            remediation_hint=dto.diagnosis.remediation_hint,
        ),
        meter_asset=(
            MeterAssetSummaryResponse(
                id=meter.id,
                meter_serial=meter.meter_serial,
                hes_vendor=(binding.hes_vendor if binding is not None else None),
                hes_endpoint_key=(binding.hes_endpoint_key if binding is not None else None),
                service_point_id=meter.service_point_code,
                transformer_id=(topo.transformer_id if topo is not None else None),
                feeder_id=(topo.feeder_id if topo is not None else None),
                status=meter.lifecycle_status.value,
            )
            if meter is not None
            else None
        ),
        batches=[
            LineageBatchSummaryResponse(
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
            for b in dto.batches
        ],
        extraction_job_id=dto.extraction_job.id if dto.extraction_job is not None else None,
        extraction_job_status=(
            dto.extraction_job.status.value if dto.extraction_job is not None else None
        ),
        deliveries=[
            LineageDeliverySummaryResponse(
                id=d.id,
                target_system=d.target_system,
                transport=d.transport.value,
                status=d.status.value,
                external_ack_id=d.external_ack_id,
                http_status_code=d.http_status_code,
                error_code=d.error_code,
            )
            for d in dto.deliveries
        ],
        meter_event_ids=[ev.id for ev in dto.meter_events],
        service_order_id=dto.service_order.id if dto.service_order is not None else None,
        work_order_id=dto.work_order.id if dto.work_order is not None else None,
        traces=[
            LineageTraceItemResponse(
                trace_id=t.trace_id,
                parent_trace_id=t.parent_trace_id,
                original_trace_id=t.original_trace_id,
                correlation_id=t.correlation_id,
                status=t.status.value if isinstance(t.status, TraceStatus) else str(t.status),
                primary_layer=t.primary_layer,
                replay_count=t.replay_count,
                created_at=(
                    t.created_at.isoformat() if isinstance(t.created_at, datetime) else t.created_at
                ),
            )
            for t in dto.traces
        ],
    )
