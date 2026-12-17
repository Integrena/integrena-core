"""Co-located CQRS use cases for Utility Calendar & Remote Device Command Batches."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from audit import OperatorAuditEntry
from energy_api_plugin.ports import EnergyOpsStorePort
from energy_canonical import (
    CalendarEventKind,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
    EnergyAuditAction,
    UtilityCalendarEvent,
)
from http_api import (
    AuthenticatedOperator,
    IngressTemporalDispatcherPort,
    OpsPage,
    PlatformOpsStorePort,
    validate_audit_resource_id,
    validate_operator_reason,
)
from seedwork import ConflictError, DomainError, NotFoundError, Result, TransientError


@dataclass(frozen=True)
class ListCalendarEventsQuery:
    start_date: date | None = None
    end_date: date | None = None
    active_only: bool = True


@dataclass(frozen=True)
class CreateCalendarEventCommand:
    event_date: date
    kind: CalendarEventKind
    name: str
    reason: str
    scope_feeder_id: str | None = None
    is_active: bool = True


@dataclass(frozen=True)
class DeleteCalendarEventCommand:
    event_id: str
    reason: str


@dataclass(frozen=True)
class ListDeviceCommandBatchesQuery:
    status: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class CancelDisconnectBatchCommand:
    batch_id: str
    reason: str


@dataclass(frozen=True)
class CancelDisconnectBatchResultDTO:
    batch_id: str
    workflow_id: str
    signal_delivered: bool


class ListCalendarEventsUseCase:
    """List utility holidays, festivals, and moratoriums."""

    def __init__(self, *, policy_repo: DisconnectPolicyRepositoryPort) -> None:
        self._policy_repo = policy_repo

    async def execute(
        self, query: ListCalendarEventsQuery
    ) -> Result[tuple[UtilityCalendarEvent, ...], DomainError]:
        events = await self._policy_repo.list_calendar_events(
            start_date=query.start_date,
            end_date=query.end_date,
            active_only=query.active_only,
        )
        return Result.ok(events)


class CreateCalendarEventUseCase:
    """Create a utility holiday/festival/moratorium calendar entry with an audit trail."""

    def __init__(
        self,
        *,
        policy_repo: DisconnectPolicyRepositoryPort,
        platform_ops_store: PlatformOpsStorePort,
    ) -> None:
        self._policy_repo = policy_repo
        self._platform_ops = platform_ops_store

    async def execute(
        self,
        command: CreateCalendarEventCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[UtilityCalendarEvent, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        created_res = UtilityCalendarEvent.create(
            event_date=command.event_date,
            kind=command.kind,
            name=command.name,
            scope_feeder_id=command.scope_feeder_id,
            is_active=command.is_active,
        )
        if created_res.is_err:
            return Result.fail(created_res.unwrap_err())
        candidate = created_res.unwrap()
        audit_res = await self._platform_ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=EnergyAuditAction.CALENDAR_EVENT_CREATE.value,
                resource_type="utility_calendar_event",
                resource_id=candidate.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "event_date": candidate.event_date.isoformat(),
                    "kind": candidate.kind.value,
                    "scope_feeder_id": candidate.scope_feeder_id or "UTILITY_WIDE",
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        return await self._policy_repo.save_calendar_event(candidate)


class DeleteCalendarEventUseCase:
    """Delete a utility calendar event with an immutable audit entry."""

    def __init__(
        self,
        *,
        policy_repo: DisconnectPolicyRepositoryPort,
        platform_ops_store: PlatformOpsStorePort,
    ) -> None:
        self._policy_repo = policy_repo
        self._platform_ops = platform_ops_store

    async def execute(
        self,
        command: DeleteCalendarEventCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[bool, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        id_res = validate_audit_resource_id(
            command.event_id,
            field_name="event_id",
            code="INVALID_CALENDAR_EVENT_ID",
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        clean_id = id_res.unwrap()

        existing_events = await self._policy_repo.list_calendar_events(active_only=False)
        existing = next((ev for ev in existing_events if ev.id == clean_id), None)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CALENDAR_EVENT_NOT_FOUND",
                    message=f"Utility calendar event '{clean_id}' was not found.",
                    remediation_hint="Verify the event ID from GET /api/v1/energy/calendar.",
                )
            )
        audit_res = await self._platform_ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=EnergyAuditAction.CALENDAR_EVENT_DELETE.value,
                resource_type="utility_calendar_event",
                resource_id=existing.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "event_date": existing.event_date.isoformat(),
                    "kind": existing.kind.value,
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        del_res = await self._policy_repo.delete_calendar_event(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        if not del_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code="CALENDAR_EVENT_NOT_FOUND",
                    message=f"Utility calendar event '{existing.id}' was already deleted.",
                    remediation_hint="Verify the event ID from GET /api/v1/energy/calendar.",
                )
            )
        return Result.ok(True)


class ListDeviceCommandBatchesUseCase:
    """List remote device command batches for operational monitoring."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops = ops_store

    async def execute(
        self, query: ListDeviceCommandBatchesQuery
    ) -> Result[OpsPage[DeviceCommandBatch], DomainError]:
        page = await self._ops.list_device_command_batches(
            status=query.status,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(page)


class CancelDisconnectBatchUseCase:
    """Signal an in-flight RemoteDisconnectBatchWorkflow to cancel pending/async commands."""

    def __init__(
        self,
        *,
        command_repo: DeviceCommandRepositoryPort,
        ingress_dispatcher: IngressTemporalDispatcherPort | None,
        platform_ops_store: PlatformOpsStorePort,
    ) -> None:
        self._command_repo = command_repo
        self._dispatcher = ingress_dispatcher
        self._platform_ops = platform_ops_store

    async def execute(
        self,
        command: CancelDisconnectBatchCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[CancelDisconnectBatchResultDTO, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        batch = await self._command_repo.get_batch_by_id(command.batch_id)
        if batch is None:
            return Result.fail(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{command.batch_id}' was not found.",
                    remediation_hint="Verify batch_id from GET /api/v1/energy/command-batches.",
                )
            )
        if batch.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_ALREADY_TERMINAL",
                    message=(
                        f"DeviceCommandBatch '{batch.id}' is already terminal "
                        f"({batch.status.value}) and cannot be cancelled."
                    ),
                    remediation_hint="Only active batches may be cancelled.",
                )
            )
        workflow_id = (batch.temporal_workflow_id or "").strip()
        if not workflow_id:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_MISSING_WORKFLOW",
                    message=f"DeviceCommandBatch '{batch.id}' has no linked Temporal workflow ID.",
                    remediation_hint="Inspect batch lineage before retrying cancellation.",
                )
            )
        if self._dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_DISPATCHER_UNAVAILABLE",
                    message="Temporal workflow dispatcher is not available on this API instance.",
                    remediation_hint="Verify Temporal connectivity before cancelling batches.",
                )
            )

        audit_res = await self._platform_ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=EnergyAuditAction.DISCONNECT_BATCH_CANCEL.value,
                resource_type="device_command_batch",
                resource_id=batch.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "workflow_id": workflow_id,
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        sig_res = await self._dispatcher.signal_command_workflow(
            workflow_id=workflow_id,
            signal_name="cancel_batch",
            payload={
                "reason": clean_reason,
                "requested_by": operator.subject,
            },
        )
        if sig_res.is_err:
            return Result.fail(sig_res.unwrap_err())
        delivered = sig_res.unwrap()
        if not delivered:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_WORKFLOW_NOT_RUNNING",
                    message=(
                        f"Temporal workflow '{workflow_id}' for batch '{batch.id}' is no longer "
                        "running; cancel signal was not delivered."
                    ),
                    remediation_hint="Refresh batch status to inspect its terminal outcome.",
                )
            )
        return Result.ok(
            CancelDisconnectBatchResultDTO(
                batch_id=batch.id,
                workflow_id=workflow_id,
                signal_delivered=True,
            )
        )
