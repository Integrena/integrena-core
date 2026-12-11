"""Co-located CQRS Use Cases for native Temporal Workflow & Schedule inspection and audited controls."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

import structlog

from api.application._validation import (
    validate_audit_resource_id,
    validate_operator_reason,
    validate_optional_run_id,
)
from api.ports import AuthenticatedOperator, OpsStorePort, WorkflowOperationsPort
from canonical import OperatorAuditAction, OperatorAuditEntry
from seedwork import DomainError, Result
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
)

logger = structlog.get_logger(__name__)


class WorkflowControlActionStatus(StrEnum):
    """Canonical result statuses returned by audited workflow/schedule control actions."""

    CANCELED = "CANCELED"
    TERMINATED = "TERMINATED"
    PAUSED = "PAUSED"
    ACTIVE = "ACTIVE"
    TRIGGERED = "TRIGGERED"


@dataclass(frozen=True)
class ListWorkflowsQuery:
    status: WorkflowExecutionStatus | None = None
    workflow_type: str | None = None
    task_queue: str | None = None
    workflow_id_prefix: str | None = None
    page_size: int = 25
    next_page_token: str | None = None


@dataclass(frozen=True)
class GetWorkflowDetailQuery:
    workflow_id: str
    run_id: str | None = None


@dataclass(frozen=True)
class CancelWorkflowCommand:
    workflow_id: str
    reason: str
    operator: AuthenticatedOperator
    run_id: str | None = None


@dataclass(frozen=True)
class TerminateWorkflowCommand:
    workflow_id: str
    reason: str
    operator: AuthenticatedOperator
    run_id: str | None = None


@dataclass(frozen=True)
class ListSchedulesQuery:
    page_size: int = 25
    next_page_token: str | None = None


@dataclass(frozen=True)
class PauseScheduleCommand:
    schedule_id: str
    reason: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class UnpauseScheduleCommand:
    schedule_id: str
    reason: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class TriggerScheduleCommand:
    schedule_id: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class AuditedWorkflowActionDto:
    status: WorkflowControlActionStatus
    resource_id: str
    audit_log_id: str


class ListWorkflowsUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(
        self, query: ListWorkflowsQuery
    ) -> Result[WorkflowExecutionPage, DomainError]:
        return await self._workflow_ops.list_workflows(
            status=query.status,
            workflow_type=query.workflow_type,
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


class CancelWorkflowUseCase:
    """Fail-closed NERC CIP audited workflow cancellation (validates & persists audit BEFORE Temporal)."""

    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: CancelWorkflowCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.workflow_id, field_name="workflow_id", code="INVALID_WORKFLOW_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = validate_optional_run_id(command.run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        cleaned_run_id = run_res.unwrap()
        reason = reason_res.unwrap()
        metadata = command.operator.audit_context_metadata()
        metadata["workflow_id"] = cleaned_id
        if cleaned_run_id is not None:
            metadata["run_id"] = cleaned_run_id

        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=OperatorAuditAction.WORKFLOW_CANCEL.value,
            resource_type="workflow",
            resource_id=cleaned_id,
            reason=reason,
            metadata=metadata,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "workflow_cancel_audit_failed",
                workflow_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        cancel_res = await self._workflow_ops.cancel_workflow(
            workflow_id=cleaned_id,
            reason=reason,
            run_id=cleaned_run_id,
        )
        if cancel_res.is_err:
            err = cancel_res.unwrap_err()
            logger.error(
                "workflow_cancel_temporal_failed",
                workflow_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)

        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.CANCELED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class TerminateWorkflowUseCase:
    """Fail-closed NERC CIP audited workflow termination (validates & persists audit BEFORE Temporal)."""

    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: TerminateWorkflowCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.workflow_id, field_name="workflow_id", code="INVALID_WORKFLOW_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = validate_optional_run_id(command.run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        cleaned_run_id = run_res.unwrap()
        reason = reason_res.unwrap()
        metadata = command.operator.audit_context_metadata()
        metadata["workflow_id"] = cleaned_id
        if cleaned_run_id is not None:
            metadata["run_id"] = cleaned_run_id

        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=OperatorAuditAction.WORKFLOW_TERMINATE.value,
            resource_type="workflow",
            resource_id=cleaned_id,
            reason=reason,
            metadata=metadata,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "workflow_terminate_audit_failed",
                workflow_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        term_res = await self._workflow_ops.terminate_workflow(
            workflow_id=cleaned_id,
            reason=reason,
            run_id=cleaned_run_id,
        )
        if term_res.is_err:
            err = term_res.unwrap_err()
            logger.error(
                "workflow_terminate_temporal_failed",
                workflow_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)

        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.TERMINATED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class ListSchedulesUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(self, query: ListSchedulesQuery) -> Result[WorkflowSchedulePage, DomainError]:
        return await self._workflow_ops.list_schedules(
            page_size=query.page_size,
            next_page_token=query.next_page_token,
        )


class PauseScheduleUseCase:
    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: PauseScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.schedule_id, field_name="schedule_id", code="INVALID_SCHEDULE_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        reason = reason_res.unwrap()
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=OperatorAuditAction.SCHEDULE_PAUSE.value,
            resource_type="schedule",
            resource_id=cleaned_id,
            reason=reason,
            metadata=command.operator.audit_context_metadata(),
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "schedule_pause_audit_failed",
                schedule_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        pause_res = await self._workflow_ops.pause_schedule(
            schedule_id=cleaned_id,
            note=reason,
        )
        if pause_res.is_err:
            err = pause_res.unwrap_err()
            logger.error(
                "schedule_pause_temporal_failed",
                schedule_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.PAUSED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class UnpauseScheduleUseCase:
    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: UnpauseScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.schedule_id, field_name="schedule_id", code="INVALID_SCHEDULE_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        reason = reason_res.unwrap()
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=OperatorAuditAction.SCHEDULE_UNPAUSE.value,
            resource_type="schedule",
            resource_id=cleaned_id,
            reason=reason,
            metadata=command.operator.audit_context_metadata(),
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "schedule_unpause_audit_failed",
                schedule_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        unpause_res = await self._workflow_ops.unpause_schedule(
            schedule_id=cleaned_id,
            note=reason,
        )
        if unpause_res.is_err:
            err = unpause_res.unwrap_err()
            logger.error(
                "schedule_unpause_temporal_failed",
                schedule_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.ACTIVE,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class TriggerScheduleUseCase:
    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: TriggerScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        id_res = validate_audit_resource_id(
            command.schedule_id, field_name="schedule_id", code="INVALID_SCHEDULE_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=OperatorAuditAction.SCHEDULE_TRIGGER.value,
            resource_type="schedule",
            resource_id=cleaned_id,
            reason="On-demand operator trigger from Operations Cockpit",
            metadata=command.operator.audit_context_metadata(),
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "schedule_trigger_audit_failed",
                schedule_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        trigger_res = await self._workflow_ops.trigger_schedule(schedule_id=cleaned_id)
        if trigger_res.is_err:
            err = trigger_res.unwrap_err()
            logger.error(
                "schedule_trigger_temporal_failed",
                schedule_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.TRIGGERED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )
