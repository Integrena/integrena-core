"""Co-located CQRS queries for listing Temporal workflows, details, and schedules."""

from __future__ import annotations

from dataclasses import dataclass

from api.ports import WorkflowOperationsPort
from seedwork import DomainError, Result
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
)


@dataclass(frozen=True)
class ListWorkflowsQuery:
    status: WorkflowExecutionStatus | None = None
    workflow_type: str | None = None
    workflow_types: tuple[str, ...] | None = None
    task_queue: str | None = None
    workflow_id_prefix: str | None = None
    page_size: int = 25
    next_page_token: str | None = None


@dataclass(frozen=True)
class GetWorkflowDetailQuery:
    workflow_id: str
    run_id: str | None = None


@dataclass(frozen=True)
class ListSchedulesQuery:
    page_size: int = 25
    next_page_token: str | None = None


class ListWorkflowsUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(
        self, query: ListWorkflowsQuery
    ) -> Result[WorkflowExecutionPage, DomainError]:
        return await self._workflow_ops.list_workflows(
            status=query.status,
            workflow_type=query.workflow_type,
            workflow_types=query.workflow_types,
            task_queue=query.task_queue,
            workflow_id_prefix=query.workflow_id_prefix,
            page_size=query.page_size,
            next_page_token=query.next_page_token,
        )


class GetWorkflowDetailUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(
        self, query: GetWorkflowDetailQuery
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        return await self._workflow_ops.get_workflow_detail(
            workflow_id=query.workflow_id,
            run_id=query.run_id,
        )


class ListSchedulesUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(self, query: ListSchedulesQuery) -> Result[WorkflowSchedulePage, DomainError]:
        return await self._workflow_ops.list_schedules(
            page_size=query.page_size,
            next_page_token=query.next_page_token,
        )
