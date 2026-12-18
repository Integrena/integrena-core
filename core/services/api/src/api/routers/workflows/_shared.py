"""Shared Pydantic schemas and helper utilities for workflow API endpoints."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import NoReturn

import structlog
from fastapi import HTTPException
from pydantic import BaseModel, Field, field_validator

from api.application.workflows import (
    WorkflowPresentationResolver,
    workflow_types_for_category,
)
from api.ports import ApiRuntime, WorkflowOperationsPort, resolve_module_catalog
from http_api import (
    RecordLineageDeliveryResponse,
    RecordRawEventLineageResponse,
    raise_http_for_domain_error,
    strip_tenant_workflow_prefix,
)
from seedwork import TransientError
from temporal import (
    WorkflowCatalogEntryDto,
    WorkflowCategory,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)

logger = structlog.get_logger(__name__)

RESERVED_WORKFLOW_POST_SUFFIXES: tuple[str, ...] = ("/cancel", "/terminate")
RESERVED_SCHEDULE_POST_SUFFIXES: tuple[str, ...] = ("/pause", "/unpause", "/trigger")


def raise_method_not_allowed(message: str, *, allow: str = "POST") -> NoReturn:
    raise HTTPException(
        status_code=405,
        detail={
            "code": "METHOD_NOT_ALLOWED",
            "message": message,
            "remediation_hint": f"Retry this control action using HTTP {allow}.",
        },
        headers={"Allow": allow},
    )


def require_workflow_ops(runtime: ApiRuntime) -> WorkflowOperationsPort:
    if runtime.workflow_ops is None:
        logger.error("workflow_ops_runtime_not_configured")
        raise_http_for_domain_error(
            TransientError(
                code="TEMPORAL_UNAVAILABLE",
                message="Workflow inspection runtime is not configured.",
                remediation_hint="Verify Temporal client wiring on ApiRuntime.",
            )
        )
    return runtime.workflow_ops


class WorkflowSummaryResponse(BaseModel):
    workflow_id: str
    run_id: str
    workflow_type: str
    display_name: str
    category: str
    trigger_label: str
    target_summary: str | None = None
    status: str
    task_queue: str
    start_time_utc: datetime | None
    close_time_utc: datetime | None
    execution_duration_ms: int | None
    history_length: int


class WorkflowListResponse(BaseModel):
    items: list[WorkflowSummaryResponse]
    next_page_token: str | None


class WorkflowCatalogItemResponse(BaseModel):
    workflow_type: str
    display_name: str
    category: str
    trigger_kind: str
    task_queue: str
    description: str
    latest_run_id: str | None = None
    latest_run_status: str | None = None
    latest_run_started_at_utc: datetime | None = None


class WorkflowCatalogListResponse(BaseModel):
    items: list[WorkflowCatalogItemResponse]


class WorkflowTimelineStepResponse(BaseModel):
    event_id: int
    step_kind: str
    name: str
    status: str
    attempt: int
    timestamp_utc: datetime | None
    duration_ms: int | None
    error_message: str | None


class WorkflowBatchRecordResponse(BaseModel):
    entity_key: str
    record_id: str
    display_key: str
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None
    delivery_status: str | None = None


class WorkflowDetailResponse(BaseModel):
    summary: WorkflowSummaryResponse
    steps: list[WorkflowTimelineStepResponse]
    history_truncated: bool
    total_history_length: int
    correlation_id: str | None = None
    raw_event: RecordRawEventLineageResponse | None = None
    deliveries: list[RecordLineageDeliveryResponse] = Field(default_factory=list)
    batch_records: list[WorkflowBatchRecordResponse] = Field(default_factory=list)


class ScheduleSummaryResponse(BaseModel):
    schedule_id: str
    workflow_type: str
    display_name: str
    category: str
    target_summary: str | None = None
    paused: bool
    notes: str | None
    cadence_label: str
    next_action_utc: datetime | None
    recent_action_count: int


class ScheduleListResponse(BaseModel):
    items: list[ScheduleSummaryResponse]
    next_page_token: str | None


class WorkflowReasonRequest(BaseModel):
    reason: str = Field(..., min_length=5, max_length=500)
    run_id: str | None = Field(default=None, max_length=128)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class WorkflowActionResponse(BaseModel):
    status: str
    resource_id: str
    audit_log_id: str


async def build_presentation_resolver(
    runtime: ApiRuntime,
    *,
    needs_connection_lookup: bool = True,
) -> WorkflowPresentationResolver:
    bundle = resolve_module_catalog(runtime)
    plugin_presenter = runtime.module_extensions.workflow_presentation_resolver
    if not needs_connection_lookup or runtime.connection_repo is None:
        return WorkflowPresentationResolver(
            workflow_catalog=bundle.workflow_catalog,
            presentation_resolver=plugin_presenter,
        )
    connections = await runtime.connection_repo.list_connections()
    entities = await runtime.connection_repo.list_all_entities()
    return WorkflowPresentationResolver(
        connections=connections,
        entities=entities,
        workflow_catalog=bundle.workflow_catalog,
        presentation_resolver=plugin_presenter,
    )


def sync_workflow_types(
    workflow_catalog: Sequence[WorkflowCatalogEntryDto],
) -> frozenset[str]:
    return frozenset(
        workflow_types_for_category(WorkflowCategory.CONNECTION_SYNC, catalog=workflow_catalog)
    )


def needs_sync_lookup_for_workflows(
    items: tuple[WorkflowExecutionSummary, ...],
    *,
    sync_workflow_types_set: frozenset[str] = frozenset(),
) -> bool:
    return any(
        strip_tenant_workflow_prefix(item.workflow_id).startswith("sync:")
        or item.workflow_type in sync_workflow_types_set
        for item in items
    )


def needs_sync_lookup_for_schedules(
    items: tuple[WorkflowScheduleSummary, ...],
    *,
    sync_workflow_types_set: frozenset[str] = frozenset(),
) -> bool:
    return any(
        strip_tenant_workflow_prefix(item.schedule_id).startswith("sync-sched-")
        or item.workflow_type in sync_workflow_types_set
        for item in items
    )
