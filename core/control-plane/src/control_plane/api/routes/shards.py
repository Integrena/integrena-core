"""FastAPI routes for Control Plane Data Plane shard registry and virtual bucket ring."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request, status
from pydantic import BaseModel, Field

from control_plane.api.deps import enforce_platform_scope, require_control_plane_runtime
from control_plane.application import (
    AssignVirtualBucketsCommand,
    AssignVirtualBucketsUseCase,
    BucketSliceInput,
    RegisterDatabaseShardCommand,
    RegisterDatabaseShardUseCase,
)
from control_plane.domain import ControlPlaneCapability, ShardPlacementStrategy, ShardState
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error

router = APIRouter(prefix="/api/v1/control/shards", tags=["control-plane-shards"])

_ShardsWriteOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(ControlPlaneCapability.SHARDS_WRITE.value, resource_type="control_shard")
    ),
]
_ShardsReadOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(ControlPlaneCapability.SHARDS_READ.value, resource_type="control_shard")
    ),
]


class RegisterShardRequest(BaseModel):
    shard_id: str = Field(min_length=1, max_length=128)
    shard_name: str = Field(min_length=1, max_length=255)
    writer_dsn: str = Field(min_length=1, max_length=1024)
    reader_dsn: str = Field(min_length=1, max_length=1024)
    routing_strategy: ShardPlacementStrategy = ShardPlacementStrategy.TENANT_REGISTRY
    status: ShardState = ShardState.ACTIVE


class ShardResponse(BaseModel):
    shard_id: str
    shard_name: str
    routing_strategy: ShardPlacementStrategy
    status: ShardState


class BucketSliceRequest(BaseModel):
    bucket_start: int = Field(ge=0, le=4095)
    bucket_end: int = Field(ge=0, le=4095)
    shard_id: str = Field(min_length=1, max_length=128)


class AssignVirtualBucketsRequest(BaseModel):
    app_slug: str = Field(min_length=1, max_length=64)
    slices: list[BucketSliceRequest]


class BucketRangeResponse(BaseModel):
    assignment_id: str
    app_slug: str
    bucket_start: int
    bucket_end: int
    shard_id: str


@router.post("", response_model=ShardResponse, status_code=status.HTTP_201_CREATED)
async def register_shard(
    body: RegisterShardRequest,
    request: Request,
    operator: _ShardsWriteOp,
) -> ShardResponse:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    res = await RegisterDatabaseShardUseCase(shard_placement=rt.shard_placement).execute(
        RegisterDatabaseShardCommand(
            shard_id=body.shard_id,
            shard_name=body.shard_name,
            writer_dsn=body.writer_dsn,
            reader_dsn=body.reader_dsn,
            routing_strategy=body.routing_strategy,
            status=body.status,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    spec = res.unwrap()
    return ShardResponse(
        shard_id=spec.shard_id,
        shard_name=spec.shard_name,
        routing_strategy=spec.routing_strategy,
        status=spec.status,
    )


@router.get("", response_model=list[ShardResponse])
async def list_shards(
    request: Request,
    operator: _ShardsReadOp,
) -> list[ShardResponse]:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    shards = await rt.shard_placement.list_shards()
    return [
        ShardResponse(
            shard_id=s.shard_id,
            shard_name=s.shard_name,
            routing_strategy=s.routing_strategy,
            status=s.status,
        )
        for s in shards
    ]


@router.put("/buckets", response_model=list[BucketRangeResponse])
async def assign_virtual_buckets(
    body: AssignVirtualBucketsRequest,
    request: Request,
    operator: _ShardsWriteOp,
) -> list[BucketRangeResponse]:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    res = await AssignVirtualBucketsUseCase(shard_placement=rt.shard_placement).execute(
        AssignVirtualBucketsCommand(
            app_slug=body.app_slug,
            slices=tuple(
                BucketSliceInput(
                    bucket_start=s.bucket_start,
                    bucket_end=s.bucket_end,
                    shard_id=s.shard_id,
                )
                for s in body.slices
            ),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return [
        BucketRangeResponse(
            assignment_id=r.assignment_id,
            app_slug=r.app_slug,
            bucket_start=r.bucket_start,
            bucket_end=r.bucket_end,
            shard_id=r.shard_id,
        )
        for r in res.unwrap()
    ]


__all__ = ["router"]
