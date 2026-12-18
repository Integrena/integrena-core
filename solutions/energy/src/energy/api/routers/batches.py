"""AMI Batches, Bronze Byte-Range Raw Snippet, and Quarantine Workbench HTTP endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import AwareDatetime, BaseModel, Field

from authz import PlatformCapability
from energy.api.application import (
    MAX_RAW_SNIPPET_BYTES,
    GetRawSnippetQuery,
    GetRawSnippetUseCase,
    ListBatchesQuery,
    ListBatchesUseCase,
    QueryBatchQuarantineQuery,
    QueryBatchQuarantineUseCase,
    ReprocessQuarantineCommand,
    TriggerQuarantineReprocessUseCase,
)
from energy.api.state import (
    require_energy_ops_store,
    require_energy_state,
    require_host_platform_ops_store,
)
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
)
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error

router = APIRouter(prefix="/api/v1/batches", tags=["batches"])


class BatchManifestResponse(BaseModel):
    id: str
    hes_vendor: str
    hes_endpoint_key: str
    correlation_id: str | None = None
    bronze_uri: str
    bronze_sha256: str
    bronze_bytes: int
    silver_uri: str | None = None
    quarantine_uri: str | None = None
    raw_row_count: int
    valid_row_count: int
    quarantined_row_count: int
    duplicate_row_count: int
    is_zero_loss_balanced: bool
    status: str
    received_at_utc: datetime
    normalized_at_utc: datetime | None = None


class BatchesListResponse(BaseModel):
    items: list[BatchManifestResponse]
    total_count: int


class RawSnippetResponse(BaseModel):
    batch_id: str
    bronze_uri: str
    bronze_sha256: str
    offset: int
    bytes_returned: int
    content_utf8: str


class QuarantineRowResponse(BaseModel):
    meter_serial: str
    reason_code: str
    remediation_hint: str
    interval_start_utc: str | None = None
    obis_code: str | None = None
    raw_value: str | None = None
    detail: str | None = None
    raw_byte_offset: int | None = None
    raw_byte_length: int | None = None


class QuarantinePageResponse(BaseModel):
    batch_id: str
    total_count: int
    rows: list[QuarantineRowResponse]


class ReprocessQuarantineRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=500)


class ReprocessQuarantineResponse(BaseModel):
    batch_id: str
    quarantine_uri: str
    reprocess_workflow_id: str
    audit_log_id: str


def _batch_to_response(b: BatchManifest) -> BatchManifestResponse:
    return BatchManifestResponse(
        id=b.id,
        hes_vendor=b.hes_vendor,
        hes_endpoint_key=b.hes_endpoint_key,
        correlation_id=b.correlation_id,
        bronze_uri=b.bronze_uri,
        bronze_sha256=b.bronze_sha256,
        bronze_bytes=b.bronze_bytes,
        silver_uri=b.silver_uri,
        quarantine_uri=b.quarantine_uri,
        raw_row_count=b.raw_row_count,
        valid_row_count=b.valid_row_count,
        quarantined_row_count=b.quarantined_row_count,
        duplicate_row_count=b.duplicate_row_count,
        is_zero_loss_balanced=b.is_zero_loss_balanced,
        status=b.status.value,
        received_at_utc=b.received_at_utc,
        normalized_at_utc=b.normalized_at_utc,
    )


@router.get("", response_model=BatchesListResponse)
async def list_batches(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="batch_manifest")),
    ],
    status: Annotated[BatchStatus | None, Query()] = None,
    hes_vendor: Annotated[str | None, Query()] = None,
    correlation_id: Annotated[str | None, Query()] = None,
    from_utc: Annotated[AwareDatetime | None, Query()] = None,
    to_utc: Annotated[AwareDatetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> BatchesListResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    page = await ListBatchesUseCase(ops_store=ops_store).execute(
        ListBatchesQuery(
            status=status,
            hes_vendor=hes_vendor,
            correlation_id=correlation_id,
            from_utc=from_utc,
            to_utc=to_utc,
            limit=limit,
            offset=offset,
        )
    )
    return BatchesListResponse(
        items=[_batch_to_response(b) for b in page.items],
        total_count=page.total_count,
    )


@router.get("/{batch_id}/raw-snippet", response_model=RawSnippetResponse)
async def get_batch_raw_snippet(
    batch_id: str,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="batch_manifest",
                resource_id_param="batch_id",
            )
        ),
    ],
    offset: Annotated[int, Query(ge=0)] = 0,
    length: Annotated[int, Query(ge=1, le=MAX_RAW_SNIPPET_BYTES)] = 4096,
) -> RawSnippetResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    res = await GetRawSnippetUseCase(
        ops_store=ops_store,
        object_storage=state.object_storage,
    ).execute(GetRawSnippetQuery(batch_id=batch_id, offset=offset, length=length))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return RawSnippetResponse(
        batch_id=dto.batch_id,
        bronze_uri=dto.bronze_uri,
        bronze_sha256=dto.bronze_sha256,
        offset=dto.offset,
        bytes_returned=dto.bytes_returned,
        content_utf8=dto.content_utf8,
    )


@router.get("/{batch_id}/quarantine", response_model=QuarantinePageResponse)
async def get_batch_quarantine(
    batch_id: str,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="quarantine_batch",
                resource_id_param="batch_id",
            )
        ),
    ],
    reason_code: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> QuarantinePageResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    res = await QueryBatchQuarantineUseCase(
        ops_store=ops_store,
        quarantine_query=state.quarantine_query,
    ).execute(
        QueryBatchQuarantineQuery(
            batch_id=batch_id,
            reason_code=reason_code,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return QuarantinePageResponse(
        batch_id=page.batch_id,
        total_count=page.total_count,
        rows=[
            QuarantineRowResponse(
                meter_serial=r.meter_serial,
                reason_code=r.reason_code,
                remediation_hint=r.remediation_hint,
                interval_start_utc=r.interval_start_utc,
                obis_code=r.obis_code,
                raw_value=r.raw_value,
                detail=r.detail,
                raw_byte_offset=r.raw_byte_offset,
                raw_byte_length=r.raw_byte_length,
            )
            for r in page.rows
        ],
    )


@router.post(
    "/{batch_id}/quarantine/reprocess",
    response_model=ReprocessQuarantineResponse,
    status_code=202,
)
async def reprocess_batch_quarantine(
    batch_id: str,
    body: ReprocessQuarantineRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="quarantine_batch",
                resource_id_param="batch_id",
            )
        ),
    ],
) -> ReprocessQuarantineResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    platform_ops_store = require_host_platform_ops_store(request)
    res = await TriggerQuarantineReprocessUseCase(
        ops_store=ops_store,
        platform_ops_store=platform_ops_store,
        temporal_ops=state.temporal_ops,
    ).execute(
        ReprocessQuarantineCommand(
            batch_id=batch_id,
            actor_subject=operator.subject,
            reason=body.reason,
            audit_metadata=operator.audit_context_metadata(),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return ReprocessQuarantineResponse(
        batch_id=out.batch_id,
        quarantine_uri=out.quarantine_uri,
        reprocess_workflow_id=out.reprocess_workflow_id,
        audit_log_id=out.audit_log_id,
    )
