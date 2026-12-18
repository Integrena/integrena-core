"""Workflow catalog and workflow execution list endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from api.application.workflows import (
    ListWorkflowCatalogUseCase,
    ListWorkflowsQuery,
    ListWorkflowsUseCase,
)
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.routers.workflows._shared import (
    WorkflowCatalogItemResponse,
    WorkflowCatalogListResponse,
    WorkflowListResponse,
    WorkflowSummaryResponse,
    build_presentation_resolver,
    needs_sync_lookup_for_workflows,
    require_workflow_ops,
    sync_workflow_types,
)
from api.runtime import get_api_runtime
from authz import PlatformCapability
from http_api import RequireCapability, raise_http_for_domain_error
from temporal import WorkflowCategory, WorkflowExecutionStatus

router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])


@router.get("/catalog", response_model=WorkflowCatalogListResponse)
async def list_workflow_catalog(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="workflows")),
    ],
) -> WorkflowCatalogListResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    use_case = ListWorkflowCatalogUseCase(
        workflow_ops=require_workflow_ops(runtime),
        catalog=bundle.workflow_catalog,
    )
    res = await use_case.execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return WorkflowCatalogListResponse(
        items=[
            WorkflowCatalogItemResponse(
                workflow_type=item.workflow_type,
                display_name=item.display_name,
                category=item.category.value,
                trigger_kind=item.trigger_kind.value,
                task_queue=item.task_queue,
                description=item.description,
                latest_run_id=item.latest_run_id,
                latest_run_status=(
                    item.latest_run_status.value if item.latest_run_status is not None else None
                ),
                latest_run_started_at_utc=item.latest_run_started_at_utc,
            )
            for item in res.unwrap()
        ]
    )


@router.get("", response_model=WorkflowListResponse)
async def list_workflows(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="workflows")),
    ],
    status: WorkflowExecutionStatus | None = None,
    category: WorkflowCategory | None = None,
    workflow_type: str | None = Query(default=None, max_length=128),
    task_queue: str | None = Query(default=None, max_length=128),
    workflow_id_prefix: str | None = Query(default=None, max_length=128),
    page_size: int = Query(default=25, ge=1, le=100),
    next_page_token: str | None = Query(default=None, max_length=4096),
) -> WorkflowListResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    workflow_ops = require_workflow_ops(runtime)
    use_case = ListWorkflowsUseCase(workflow_ops=workflow_ops)

    cat_types = (
        workflow_types_for_cat
        if category is not None
        and workflow_type is None
        and (workflow_types_for_cat := _workflow_types_for_cat(bundle.workflow_catalog, category))
        is not None
        else None
    )
    if cat_types is not None and not cat_types:
        return WorkflowListResponse(items=[], next_page_token=None)
    res = await use_case.execute(
        ListWorkflowsQuery(
            status=status,
            workflow_type=workflow_type,
            workflow_types=cat_types,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
            page_size=page_size,
            next_page_token=next_page_token,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    raw_items = page.items
    sync_types = sync_workflow_types(bundle.workflow_catalog)
    resolver = await build_presentation_resolver(
        runtime,
        needs_connection_lookup=needs_sync_lookup_for_workflows(
            raw_items,
            sync_workflow_types_set=sync_types,
        ),
    )

    enriched: list[WorkflowSummaryResponse] = []
    for item in raw_items:
        pres = resolver.resolve_run(item)
        if category is not None and pres.category is not category:
            continue
        enriched.append(
            WorkflowSummaryResponse(
                workflow_id=item.workflow_id,
                run_id=item.run_id,
                workflow_type=item.workflow_type,
                display_name=pres.display_name,
                category=pres.category.value,
                trigger_label=pres.trigger_label,
                target_summary=pres.target_summary,
                status=item.status.value,
                task_queue=item.task_queue,
                start_time_utc=item.start_time_utc,
                close_time_utc=item.close_time_utc,
                execution_duration_ms=item.execution_duration_ms,
                history_length=item.history_length,
            )
        )
    return WorkflowListResponse(
        items=enriched,
        next_page_token=page.next_page_token,
    )


def _workflow_types_for_cat(
    workflow_catalog: object,
    category: WorkflowCategory,
) -> tuple[str, ...]:
    from collections.abc import Sequence

    from api.application.workflows import workflow_types_for_category
    from temporal import WorkflowCatalogEntryDto

    if isinstance(workflow_catalog, Sequence):
        typed_catalog: Sequence[WorkflowCatalogEntryDto] = workflow_catalog
        return workflow_types_for_category(category, catalog=typed_catalog)
    return ()
