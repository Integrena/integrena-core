"""Dry-Run Replay Preview Diff and Audited 4-Stage Surgical Replay HTTP endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Request
from pydantic import BaseModel, Field

from api.application import (
    ExecuteReplayUseCase,
    ExecuteSurgicalReplayCommand,
    PreviewReplayUseCase,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import raise_http_for_domain_error, require_ops_store
from authz import UtilityCapability
from canonical import JsonDict
from replay import (
    ReplayPreviewRequestDTO,
    ReplayStage,
    ReplayTargetType,
)

router = APIRouter(prefix="/api/v1/replay", tags=["replay"])


class ReplayPreviewRequest(BaseModel):
    target_stage: ReplayStage
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    target_id: str = Field(..., min_length=1, max_length=128)
    modified_payload: JsonDict | None = None


class ReplayPreviewResponse(BaseModel):
    target_id: str
    target_type: str
    target_stage: str
    affected_entity_count: int
    total_record_count: int
    window_start_utc: datetime
    window_end_utc: datetime
    estimated_duration_seconds: float
    will_deliver_to_egress: bool
    requires_idempotency_key: bool


class ReplayExecuteRequest(BaseModel):
    target_stage: ReplayStage
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    target_id: str = Field(..., min_length=1, max_length=128)
    reason: str = Field(..., min_length=1, max_length=500)
    idempotency_key: str | None = Field(default=None, max_length=256)
    original_trace_id: str | None = Field(default=None, max_length=128)
    correlation_id: str | None = Field(default=None, max_length=128)
    payload_override: JsonDict | None = None


class ReplayExecuteResponse(BaseModel):
    replay_id: str
    trace_id: str
    target_stage: str
    target_type: str
    target_id: str
    status: str
    initiated_at_utc: datetime
    audit_log_id: str
    was_idempotency_hit: bool = False


@router.post("/preview", response_model=ReplayPreviewResponse)
async def preview_replay(
    body: ReplayPreviewRequest,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_OPERATOR, resource_type="replay")),
    ],
) -> ReplayPreviewResponse:
    runtime = get_api_runtime(request)
    res = await PreviewReplayUseCase(replay_coordinator=runtime.replay_coordinator).execute(
        ReplayPreviewRequestDTO(
            target_id=body.target_id,
            target_stage=body.target_stage,
            target_type=body.target_type,
            modified_payload=body.modified_payload,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return ReplayPreviewResponse(
        target_id=dto.target_id,
        target_type=dto.target_type.value,
        target_stage=dto.target_stage.value,
        affected_entity_count=dto.affected_entity_count,
        total_record_count=dto.total_record_count,
        window_start_utc=dto.window_start_utc,
        window_end_utc=dto.window_end_utc,
        estimated_duration_seconds=dto.estimated_duration_seconds,
        will_deliver_to_egress=dto.will_deliver_to_egress,
        requires_idempotency_key=dto.requires_idempotency_key,
    )


@router.post("/execute", response_model=ReplayExecuteResponse, status_code=202)
async def execute_replay(
    body: ReplayExecuteRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_REPLAY_ADMIN, resource_type="replay")),
    ],
    idempotency_key_header: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> ReplayExecuteResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    body_idem = body.idempotency_key.strip() if body.idempotency_key else ""
    header_idem = idempotency_key_header.strip() if idempotency_key_header else ""
    resolved_idem_key = body_idem or header_idem or None
    res = await ExecuteReplayUseCase(
        ops_store=ops_store,
        replay_coordinator=runtime.replay_coordinator,
    ).execute(
        ExecuteSurgicalReplayCommand(
            target_id=body.target_id,
            target_stage=body.target_stage,
            target_type=body.target_type,
            actor=operator.subject,
            reason=body.reason,
            idempotency_key=resolved_idem_key,
            payload_override=body.payload_override,
            original_trace_id=body.original_trace_id,
            correlation_id=body.correlation_id,
            audit_metadata=operator.audit_context_metadata(),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    outcome = res.unwrap()
    return ReplayExecuteResponse(
        replay_id=outcome.replay.replay_id,
        trace_id=outcome.replay.trace_id,
        target_stage=outcome.replay.target_stage.value,
        target_type=outcome.replay.target_type.value,
        target_id=outcome.replay.target_id,
        status=outcome.replay.status.value,
        initiated_at_utc=outcome.replay.initiated_at_utc,
        audit_log_id=outcome.audit_log_id,
        was_idempotency_hit=outcome.replay.was_idempotency_hit,
    )
