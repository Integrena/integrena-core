"""Read-only PipelineGraphSpec topology + live operational counts HTTP endpoint."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from api.application import ListPipelinesUseCase
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import raise_http_for_domain_error
from authz import PlatformCapability

router = APIRouter(prefix="/api/v1/pipelines", tags=["pipelines"])


class PipelineStageNodeResponse(BaseModel):
    stage_id: str
    label: str
    kind: str
    processed_24h: int = 0
    failed_24h: int = 0
    lag_count: int = 0


class PipelineEdgeResponse(BaseModel):
    source_stage_id: str
    target_stage_id: str


class PipelineSummaryResponse(BaseModel):
    pipeline_id: str
    name: str
    stages: list[PipelineStageNodeResponse]
    edges: list[PipelineEdgeResponse]


class PipelinesListResponse(BaseModel):
    items: list[PipelineSummaryResponse]


@router.get("", response_model=PipelinesListResponse)
async def list_pipelines(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="pipeline")),
    ],
) -> PipelinesListResponse:
    runtime = get_api_runtime(request)
    res = await ListPipelinesUseCase(pipeline_catalog=runtime.pipeline_catalog).execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    pipelines = res.unwrap()
    items: list[PipelineSummaryResponse] = []
    for entry in pipelines:
        metrics_by_id = {m.stage_id: m for m in entry.stage_metrics}
        stages = [
            PipelineStageNodeResponse(
                stage_id=node.stage_id,
                label=node.label,
                kind=node.kind,
                processed_24h=metrics_by_id[node.stage_id].processed_24h
                if node.stage_id in metrics_by_id
                else 0,
                failed_24h=metrics_by_id[node.stage_id].failed_24h
                if node.stage_id in metrics_by_id
                else 0,
                lag_count=metrics_by_id[node.stage_id].lag_count
                if node.stage_id in metrics_by_id
                else 0,
            )
            for node in entry.spec.stages
        ]
        edges = [
            PipelineEdgeResponse(
                source_stage_id=e.source_stage_id,
                target_stage_id=e.target_stage_id,
            )
            for e in entry.spec.edges
        ]
        items.append(
            PipelineSummaryResponse(
                pipeline_id=entry.spec.pipeline_id,
                name=entry.spec.name,
                stages=stages,
                edges=edges,
            )
        )
    return PipelinesListResponse(items=items)
