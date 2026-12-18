"""API routes and runtime wiring for the tenancy-free ``sample_saas`` reference product."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Request, status
from pydantic import BaseModel, Field

from http_api import (
    AuthenticatedOperator,
    RequireCapability,
    get_api_host,
    raise_http_for_domain_error,
)
from http_api.module_extensions import ApiHostContext, ApiModuleExtensions
from runtime.api import ApiModuleSpec
from sample_saas.domain import WorkspaceItem
from sample_saas.repository import (
    SampleWorkspaceRepositoryPort,
    SqlAlchemySampleWorkspaceRepository,
)
from seedwork import TransientError

CAP_ITEMS_READ = "sample_saas:items:read"
CAP_ITEMS_WRITE = "sample_saas:items:write"

router = APIRouter(prefix="/api/v1/sample-saas/items", tags=["sample-saas"])

_ItemsReadOp = Annotated[
    AuthenticatedOperator,
    Depends(RequireCapability(CAP_ITEMS_READ, resource_type="sample_workspace_item")),
]
_ItemsWriteOp = Annotated[
    AuthenticatedOperator,
    Depends(RequireCapability(CAP_ITEMS_WRITE, resource_type="sample_workspace_item")),
]


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class SampleSaasRuntime:
    """Strongly-typed runtime state registered under ``module_state['sample_saas']``."""

    repo: SampleWorkspaceRepositoryPort
    clock: Callable[[], datetime] = _utc_clock


class CreateWorkspaceItemRequest(BaseModel):
    slug: str = Field(min_length=1, max_length=63)
    title: str = Field(min_length=1, max_length=255)


class WorkspaceItemResponse(BaseModel):
    id: str
    slug: str
    title: str
    created_at_utc: datetime


def _to_response(item: WorkspaceItem) -> WorkspaceItemResponse:
    return WorkspaceItemResponse(
        id=item.id,
        slug=item.slug,
        title=item.title,
        created_at_utc=item.created_at_utc,
    )


def _require_runtime(request: Request) -> SampleSaasRuntime:
    host = get_api_host(request)
    raw = host.module_extensions.module_state.get("sample_saas")
    if isinstance(raw, SampleSaasRuntime):
        return raw
    raise_http_for_domain_error(
        TransientError(
            code="MODULE_RUNTIME_UNAVAILABLE",
            message="Module 'sample_saas' runtime is not initialized.",
        )
    )


@router.post("", response_model=WorkspaceItemResponse, status_code=status.HTTP_201_CREATED)
async def create_workspace_item(
    body: CreateWorkspaceItemRequest,
    request: Request,
    operator: _ItemsWriteOp,
) -> WorkspaceItemResponse:
    del operator
    rt = _require_runtime(request)
    item_res = WorkspaceItem.create(slug=body.slug, title=body.title, now_utc=rt.clock())
    if item_res.is_err:
        raise_http_for_domain_error(item_res.unwrap_err())
    saved = await rt.repo.create_item(item_res.unwrap())
    if saved.is_err:
        raise_http_for_domain_error(saved.unwrap_err())
    return _to_response(saved.unwrap())


@router.get("", response_model=list[WorkspaceItemResponse])
async def list_workspace_items(
    request: Request,
    operator: _ItemsReadOp,
) -> list[WorkspaceItemResponse]:
    del operator
    rt = _require_runtime(request)
    return [_to_response(i) for i in await rt.repo.list_items()]


def _build_extensions(ctx: ApiHostContext) -> ApiModuleExtensions:
    if ctx.db_provider is None:
        raise RuntimeError("sample_saas requires ApiHostContext.db_provider.")
    return ApiModuleExtensions(
        module_state={
            "sample_saas": SampleSaasRuntime(
                repo=SqlAlchemySampleWorkspaceRepository(db_provider=ctx.db_provider)
            )
        }
    )


def build_api_module() -> ApiModuleSpec:
    """Lazy API module factory registered on ``ModuleManifest.api_module_factory``."""
    return ApiModuleSpec(
        name="sample_saas",
        routers=(router,),
        build_extensions=_build_extensions,
    )


__all__ = [
    "CAP_ITEMS_READ",
    "CAP_ITEMS_WRITE",
    "SampleSaasRuntime",
    "build_api_module",
    "router",
]
