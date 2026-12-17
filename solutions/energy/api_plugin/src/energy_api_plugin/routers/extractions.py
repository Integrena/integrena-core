"""Extraction Jobs, Live Temporal Slice Tracker, and Audited Stage 0 Slice Replay endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import AwareDatetime, BaseModel, Field

from authz import PlatformCapability
from energy_api_plugin.application import (
    GetExtractionDetailQuery,
    GetExtractionDetailUseCase,
    ListExtractionJobsQuery,
    ListExtractionJobsUseCase,
    ReplayExtractionSliceUseCase,
    ReplaySliceCommand,
)
from energy_api_plugin.state import (
    require_energy_ops_store,
    require_energy_state,
    require_host_platform_ops_store,
)
from energy_canonical import (
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
)
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error

router = APIRouter(prefix="/api/v1/extractions", tags=["extractions"])


class ExtractionJobResponse(BaseModel):
    id: str
    correlation_id: str
    temporal_workflow_id: str
    requested_by_system: str
    range_start_utc: datetime
    range_end_utc: datetime
    delivery_mode: str
    total_slices: int
    completed_slices: int
    failed_slices: int
    status: str
    created_at_utc: datetime
    completed_at_utc: datetime | None = None


class ExtractionSliceResponse(BaseModel):
    id: str
    job_id: str
    hes_vendor: str
    hes_endpoint_key: str
    slice_start_utc: datetime
    slice_end_utc: datetime
    meter_count: int
    status: str
    batch_manifest_id: str | None = None
    last_error_code: str | None = None
    last_error_detail: str | None = None
    dispatched_at_utc: datetime | None = None
    completed_at_utc: datetime | None = None


class LiveProgressResponse(BaseModel):
    correlation_id: str
    total_slices: int
    dispatched_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int


class ExtractionsListResponse(BaseModel):
    items: list[ExtractionJobResponse]
    total_count: int


class ExtractionDetailResponse(BaseModel):
    job: ExtractionJobResponse
    slices: list[ExtractionSliceResponse]
    live_progress: LiveProgressResponse | None = None


class SliceReplayRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=500)


class SliceReplayResponse(BaseModel):
    job_id: str
    slice_id: str
    replay_workflow_id: str
    audit_log_id: str


def _job_to_response(job: ExtractionJob) -> ExtractionJobResponse:
    return ExtractionJobResponse(
        id=job.id,
        correlation_id=job.correlation_id,
        temporal_workflow_id=job.temporal_workflow_id,
        requested_by_system=job.requested_by_system,
        range_start_utc=job.range_start_utc,
        range_end_utc=job.range_end_utc,
        delivery_mode=job.delivery_mode.value,
        total_slices=job.total_slices,
        completed_slices=job.completed_slices,
        failed_slices=job.failed_slices,
        status=job.status.value,
        created_at_utc=job.created_at_utc,
        completed_at_utc=job.completed_at_utc,
    )


def _slice_to_response(slc: ExtractionSlice) -> ExtractionSliceResponse:
    return ExtractionSliceResponse(
        id=slc.id,
        job_id=slc.job_id,
        hes_vendor=slc.hes_vendor,
        hes_endpoint_key=slc.hes_endpoint_key,
        slice_start_utc=slc.slice_start_utc,
        slice_end_utc=slc.slice_end_utc,
        meter_count=slc.meter_count,
        status=slc.status.value,
        batch_manifest_id=slc.batch_manifest_id,
        last_error_code=slc.last_error_code,
        last_error_detail=slc.last_error_detail,
        dispatched_at_utc=slc.dispatched_at_utc,
        completed_at_utc=slc.completed_at_utc,
    )


@router.get("", response_model=ExtractionsListResponse)
async def list_extractions(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="extraction_job")),
    ],
    status: Annotated[ExtractionJobStatus | None, Query()] = None,
    requested_by_system: Annotated[str | None, Query()] = None,
    hes_vendor: Annotated[str | None, Query()] = None,
    from_utc: Annotated[AwareDatetime | None, Query()] = None,
    to_utc: Annotated[AwareDatetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ExtractionsListResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    page = await ListExtractionJobsUseCase(ops_store=ops_store).execute(
        ListExtractionJobsQuery(
            status=status,
            requested_by_system=requested_by_system,
            hes_vendor=hes_vendor,
            from_utc=from_utc,
            to_utc=to_utc,
            limit=limit,
            offset=offset,
        )
    )
    return ExtractionsListResponse(
        items=[_job_to_response(j) for j in page.items],
        total_count=page.total_count,
    )


@router.get("/{job_id}", response_model=ExtractionDetailResponse)
async def get_extraction_detail(
    job_id: str,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="extraction_job",
                resource_id_param="job_id",
            )
        ),
    ],
) -> ExtractionDetailResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    res = await GetExtractionDetailUseCase(
        ops_store=ops_store,
        temporal_ops=state.temporal_ops,
    ).execute(GetExtractionDetailQuery(job_id=job_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    detail = res.unwrap()
    lp = detail.live_progress
    return ExtractionDetailResponse(
        job=_job_to_response(detail.job),
        slices=[_slice_to_response(s) for s in detail.slices],
        live_progress=(
            LiveProgressResponse(
                correlation_id=lp.correlation_id,
                total_slices=lp.total_slices,
                dispatched_slices=lp.dispatched_slices,
                completed_slices=lp.completed_slices,
                failed_slices=lp.failed_slices,
                timed_out_slices=lp.timed_out_slices,
            )
            if lp is not None
            else None
        ),
    )


@router.post(
    "/{job_id}/slices/{slice_id}/replay",
    response_model=SliceReplayResponse,
    status_code=202,
)
async def replay_extraction_slice(
    job_id: str,
    slice_id: str,
    body: SliceReplayRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type="extraction_slice",
                resource_id_param="slice_id",
            )
        ),
    ],
) -> SliceReplayResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    platform_ops_store = require_host_platform_ops_store(request)
    res = await ReplayExtractionSliceUseCase(
        ops_store=ops_store,
        platform_ops_store=platform_ops_store,
        temporal_ops=state.temporal_ops,
    ).execute(
        ReplaySliceCommand(
            job_id=job_id,
            slice_id=slice_id,
            actor_subject=operator.subject,
            reason=body.reason,
            audit_metadata=operator.audit_context_metadata(),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return SliceReplayResponse(
        job_id=out.job_id,
        slice_id=out.slice_id,
        replay_workflow_id=out.replay_workflow_id,
        audit_log_id=out.audit_log_id,
    )
