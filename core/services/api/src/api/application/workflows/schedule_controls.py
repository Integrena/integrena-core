"""Co-located audited CQRS command use cases for Temporal schedule pause, unpause, and trigger."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import structlog

from api.application.workflows.models import AuditedWorkflowActionDto, WorkflowControlActionStatus
from api.ports import AuthenticatedOperator, PlatformOpsStorePort, WorkflowOperationsPort
from audit import OperatorAuditEntry, PlatformAuditAction
from http_api import validate_audit_resource_id, validate_operator_reason
from seedwork import DomainError, Result

logger = structlog.get_logger(__name__)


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


async def _execute_audited_schedule_control(
    *,
    ops_store: PlatformOpsStorePort,
    schedule_id: str,
    reason: str | None,
    default_audit_reason: str,
    operator: AuthenticatedOperator,
    audit_action: PlatformAuditAction,
    result_status: WorkflowControlActionStatus,
    audit_failure_event: str,
    temporal_failure_event: str,
    dispatch_fn: Callable[[str, str], Awaitable[Result[None, DomainError]]],
) -> Result[AuditedWorkflowActionDto, DomainError]:
    cleaned_reason = default_audit_reason
    if reason is not None:
        reason_res = validate_operator_reason(reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        cleaned_reason = reason_res.unwrap()

    id_res = validate_audit_resource_id(
        schedule_id, field_name="schedule_id", code="INVALID_SCHEDULE_ID"
    )
    if id_res.is_err:
        return Result.fail(id_res.unwrap_err())
    cleaned_id = id_res.unwrap()

    audit_entry = OperatorAuditEntry.create(
        actor_subject=operator.subject,
        action=audit_action.value,
        resource_type="schedule",
        resource_id=cleaned_id,
        reason=cleaned_reason,
        metadata=operator.audit_context_metadata(),
    )
    audit_res = await ops_store.append_audit_log(audit_entry)
    if audit_res.is_err:
        err = audit_res.unwrap_err()
        logger.error(audit_failure_event, schedule_id=cleaned_id, error_code=err.code)
        return Result.fail(err)

    control_res = await dispatch_fn(cleaned_id, cleaned_reason)
    if control_res.is_err:
        err = control_res.unwrap_err()
        logger.error(
            temporal_failure_event,
            schedule_id=cleaned_id,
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


class PauseScheduleUseCase:
    def __init__(
        self, *, workflow_ops: WorkflowOperationsPort, ops_store: PlatformOpsStorePort
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: PauseScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        return await _execute_audited_schedule_control(
            ops_store=self._ops_store,
            schedule_id=command.schedule_id,
            reason=command.reason,
            default_audit_reason="",
            operator=command.operator,
            audit_action=PlatformAuditAction.SCHEDULE_PAUSE,
            result_status=WorkflowControlActionStatus.PAUSED,
            audit_failure_event="schedule_pause_audit_failed",
            temporal_failure_event="schedule_pause_temporal_failed",
            dispatch_fn=lambda sid, note: self._workflow_ops.pause_schedule(
                schedule_id=sid, note=note
            ),
        )


class UnpauseScheduleUseCase:
    def __init__(
        self, *, workflow_ops: WorkflowOperationsPort, ops_store: PlatformOpsStorePort
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: UnpauseScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        return await _execute_audited_schedule_control(
            ops_store=self._ops_store,
            schedule_id=command.schedule_id,
            reason=command.reason,
            default_audit_reason="",
            operator=command.operator,
            audit_action=PlatformAuditAction.SCHEDULE_UNPAUSE,
            result_status=WorkflowControlActionStatus.ACTIVE,
            audit_failure_event="schedule_unpause_audit_failed",
            temporal_failure_event="schedule_unpause_temporal_failed",
            dispatch_fn=lambda sid, note: self._workflow_ops.unpause_schedule(
                schedule_id=sid, note=note
            ),
        )


class TriggerScheduleUseCase:
    def __init__(
        self, *, workflow_ops: WorkflowOperationsPort, ops_store: PlatformOpsStorePort
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: TriggerScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        return await _execute_audited_schedule_control(
            ops_store=self._ops_store,
            schedule_id=command.schedule_id,
            reason=None,
            default_audit_reason="On-demand operator trigger from Operations Cockpit",
            operator=command.operator,
            audit_action=PlatformAuditAction.SCHEDULE_TRIGGER,
            result_status=WorkflowControlActionStatus.TRIGGERED,
            audit_failure_event="schedule_trigger_audit_failed",
            temporal_failure_event="schedule_trigger_temporal_failed",
            dispatch_fn=lambda sid, _note: self._workflow_ops.trigger_schedule(schedule_id=sid),
        )
