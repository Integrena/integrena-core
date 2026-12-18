"""Co-located audited CQRS command use cases for Temporal workflow cancel and terminate."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import structlog

from api.application.workflows.models import AuditedWorkflowActionDto, WorkflowControlActionStatus
from api.ports import AuthenticatedOperator, PlatformOpsStorePort, WorkflowOperationsPort
from audit import OperatorAuditEntry, PlatformAuditAction
from http_api import validate_audit_resource_id, validate_operator_reason, validate_optional_run_id
from seedwork import DomainError, Result

logger = structlog.get_logger(__name__)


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


async def _execute_audited_workflow_control(
    *,
    ops_store: PlatformOpsStorePort,
    workflow_id: str,
    run_id: str | None,
    reason: str,
    operator: AuthenticatedOperator,
    audit_action: PlatformAuditAction,
    result_status: WorkflowControlActionStatus,
    audit_failure_event: str,
    temporal_failure_event: str,
    dispatch_fn: Callable[[str, str, str | None], Awaitable[Result[None, DomainError]]],
) -> Result[AuditedWorkflowActionDto, DomainError]:
    reason_res = validate_operator_reason(reason)
    if reason_res.is_err:
        return Result.fail(reason_res.unwrap_err())
    id_res = validate_audit_resource_id(
        workflow_id, field_name="workflow_id", code="INVALID_WORKFLOW_ID"
    )
    if id_res.is_err:
        return Result.fail(id_res.unwrap_err())
    run_res = validate_optional_run_id(run_id)
    if run_res.is_err:
        return Result.fail(run_res.unwrap_err())

    cleaned_id = id_res.unwrap()
    cleaned_run_id = run_res.unwrap()
    cleaned_reason = reason_res.unwrap()
    metadata = operator.audit_context_metadata()
    metadata["workflow_id"] = cleaned_id
    if cleaned_run_id is not None:
        metadata["run_id"] = cleaned_run_id

    audit_entry = OperatorAuditEntry.create(
        actor_subject=operator.subject,
        action=audit_action.value,
        resource_type="workflow",
        resource_id=cleaned_id,
        reason=cleaned_reason,
        metadata=metadata,
    )
    audit_res = await ops_store.append_audit_log(audit_entry)
    if audit_res.is_err:
        err = audit_res.unwrap_err()
        logger.error(audit_failure_event, workflow_id=cleaned_id, error_code=err.code)
        return Result.fail(err)

    control_res = await dispatch_fn(cleaned_id, cleaned_reason, cleaned_run_id)
    if control_res.is_err:
        err = control_res.unwrap_err()
        logger.error(
            temporal_failure_event,
            workflow_id=cleaned_id,
            audit_log_id=audit_entry.id,
            error_code=err.code,
        )
        return Result.fail(err)

    return Result.ok(
        AuditedWorkflowActionDto(
            status=result_status,
            resource_id=cleaned_id,
            audit_log_id=audit_entry.id,
        )
    )


class CancelWorkflowUseCase:
    """Fail-closed NERC CIP audited workflow cancellation."""

    def __init__(
        self, *, workflow_ops: WorkflowOperationsPort, ops_store: PlatformOpsStorePort
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: CancelWorkflowCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        return await _execute_audited_workflow_control(
            ops_store=self._ops_store,
            workflow_id=command.workflow_id,
            run_id=command.run_id,
            reason=command.reason,
            operator=command.operator,
            audit_action=PlatformAuditAction.WORKFLOW_CANCEL,
            result_status=WorkflowControlActionStatus.CANCELED,
            audit_failure_event="workflow_cancel_audit_failed",
            temporal_failure_event="workflow_cancel_temporal_failed",
            dispatch_fn=lambda wf_id, rsn, r_id: self._workflow_ops.cancel_workflow(
                workflow_id=wf_id, reason=rsn, run_id=r_id
            ),
        )


class TerminateWorkflowUseCase:
    """Fail-closed NERC CIP audited workflow termination."""

    def __init__(
        self, *, workflow_ops: WorkflowOperationsPort, ops_store: PlatformOpsStorePort
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: TerminateWorkflowCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        return await _execute_audited_workflow_control(
            ops_store=self._ops_store,
            workflow_id=command.workflow_id,
            run_id=command.run_id,
            reason=command.reason,
            operator=command.operator,
            audit_action=PlatformAuditAction.WORKFLOW_TERMINATE,
            result_status=WorkflowControlActionStatus.TERMINATED,
            audit_failure_event="workflow_terminate_audit_failed",
            temporal_failure_event="workflow_terminate_temporal_failed",
            dispatch_fn=lambda wf_id, rsn, r_id: self._workflow_ops.terminate_workflow(
                workflow_id=wf_id, reason=rsn, run_id=r_id
            ),
        )
