"""Typed in-memory fakes for workflow API, authz, and platform ops store unit tests."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from api.ports import (
    AuthenticatedOperator,
    OpsPage,
    PlatformOpsStorePort,
    WorkflowPipelineContext,
)
from audit import OperatorAuditEntry
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode, PlatformCapability
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from seedwork import AuthorizationError, DomainError, Result, TransientError
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
    WorkflowTimelineStep,
    WorkflowTimelineStepKind,
    WorkflowTimelineStepStatus,
)


class StubAuthzRuntime:
    """In-memory AuthzRuntime stub checking capability membership."""

    def __init__(
        self,
        allowed_caps: set[PlatformCapability],
        subject: str = "op@utility.local",
        roles: tuple[str, ...] = ("role_ops_operator",),
    ) -> None:
        self._allowed = allowed_caps
        self._subject = subject
        self._roles = roles

    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
        isolation_scope: str = "default",
        required_root_org_unit_id: str | None = None,
        requested_tenant_id: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        _ = (
            bearer_token,
            resource_type,
            resource_id,
            client_ip,
            isolation_scope,
            required_root_org_unit_id,
            requested_tenant_id,
        )
        if str(required_capability) not in {str(c) for c in self._allowed}:
            return Result.fail(
                AuthorizationError(
                    code="DENIED_MISSING_CAPABILITY",
                    message=f"Missing capability {required_capability}",
                )
            )
        return Result.ok(
            AuthenticatedOperator(
                subject=self._subject,
                org_unit_id=org_unit_id or "opco_root",
                actor_type=ActorType.HUMAN,
                decision=AuthzDecision(
                    effect=AuthzEffect.ALLOW,
                    reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                    effective_role_ids=self._roles,
                ),
                roles=self._roles,
            )
        )


class StubOpsStore(PlatformOpsStorePort):
    """In-memory PlatformOpsStorePort stub for audit logging and workflow pipeline context."""

    def __init__(
        self,
        *,
        fail_audit: bool = False,
        pipeline_context: WorkflowPipelineContext | None = None,
    ) -> None:
        self.audits: list[OperatorAuditEntry] = []
        self._fail_audit = fail_audit
        self._pipeline_context = pipeline_context or WorkflowPipelineContext()

    async def ping(self) -> bool:
        return True

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        _ = (
            target_system,
            status,
            correlation_id,
            external_ack_id,
            from_utc,
            to_utc,
            limit,
            offset,
        )
        return OpsPage(items=(), total_count=0)

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        _ = delivery_id
        return None

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        if self._fail_audit:
            return Result.fail(
                TransientError(code="AUDIT_WRITE_FAILED", message="Audit ledger unavailable.")
            )
        self.audits.append(entry)
        return Result.ok(entry)

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        _ = (actor_subject, action, resource_type, resource_id, from_utc, to_utc, limit, offset)
        return OpsPage(items=tuple(self.audits), total_count=len(self.audits))

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = (workflow_id, workflow_type)
        return self._pipeline_context


class StubWorkflowOps:
    """In-memory Temporal workflow operations stub recording control mutations."""

    def __init__(self, *, detail_workflow_type: str = "energy.ReplayWorkflow") -> None:
        self._detail_workflow_type = detail_workflow_type
        self.canceled: list[tuple[str, str]] = []
        self.terminated: list[tuple[str, str]] = []
        self.paused: list[tuple[str, str]] = []
        self.unpaused: list[tuple[str, str]] = []
        self.triggered: list[str] = []

    async def list_workflows(
        self,
        *,
        status: WorkflowExecutionStatus | None = None,
        workflow_type: str | None = None,
        workflow_types: Sequence[str] | None = None,
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        page_size: int = 25,
        next_page_token: str | None = None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        _ = (
            status,
            workflow_type,
            workflow_types,
            task_queue,
            workflow_id_prefix,
            page_size,
            next_page_token,
        )
        now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
        return Result.ok(
            WorkflowExecutionPage(
                items=(
                    WorkflowExecutionSummary(
                        workflow_id="sync/sap/meter:001",
                        run_id="run-1",
                        workflow_type="energy.ConnectionEntitySyncWorkflow",
                        status=WorkflowExecutionStatus.COMPLETED,
                        task_queue="default",
                        start_time_utc=now,
                        close_time_utc=now,
                        execution_duration_ms=420,
                        history_length=12,
                    ),
                ),
                next_page_token=None,
            )
        )

    async def get_workflow_detail(
        self, *, workflow_id: str, run_id: str | None = None
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        _ = run_id
        now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
        return Result.ok(
            WorkflowExecutionDetail(
                summary=WorkflowExecutionSummary(
                    workflow_id=workflow_id,
                    run_id="run-1",
                    workflow_type=self._detail_workflow_type,
                    status=WorkflowExecutionStatus.RUNNING,
                    task_queue="default",
                    start_time_utc=now,
                    close_time_utc=None,
                    execution_duration_ms=None,
                    history_length=10,
                ),
                steps=(
                    WorkflowTimelineStep(
                        event_id=1,
                        step_kind=WorkflowTimelineStepKind.WORKFLOW,
                        name=self._detail_workflow_type,
                        status=WorkflowTimelineStepStatus.STARTED,
                        attempt=1,
                        timestamp_utc=now,
                        duration_ms=None,
                    ),
                ),
                history_truncated=False,
                total_history_length=10,
            )
        )

    async def cancel_workflow(
        self, *, workflow_id: str, reason: str = "", run_id: str | None = None
    ) -> Result[None, DomainError]:
        _ = run_id
        self.canceled.append((workflow_id, reason))
        return Result.ok(None)

    async def terminate_workflow(
        self, *, workflow_id: str, reason: str, run_id: str | None = None
    ) -> Result[None, DomainError]:
        _ = run_id
        self.terminated.append((workflow_id, reason))
        return Result.ok(None)

    async def list_schedules(
        self, *, page_size: int = 25, next_page_token: str | None = None
    ) -> Result[WorkflowSchedulePage, DomainError]:
        _ = (page_size, next_page_token)
        return Result.ok(
            WorkflowSchedulePage(
                items=(
                    WorkflowScheduleSummary(
                        schedule_id="sched/meters/15m",
                        workflow_type="energy.ConnectionEntitySyncWorkflow",
                        paused=False,
                        notes=None,
                        cadence_label="Every 15m",
                        next_action_utc=datetime(2026, 12, 11, 10, 15, 0, tzinfo=UTC),
                        recent_action_count=4,
                    ),
                ),
                next_page_token=None,
            )
        )

    async def pause_schedule(self, *, schedule_id: str, note: str) -> Result[None, DomainError]:
        self.paused.append((schedule_id, note))
        return Result.ok(None)

    async def unpause_schedule(self, *, schedule_id: str, note: str) -> Result[None, DomainError]:
        self.unpaused.append((schedule_id, note))
        return Result.ok(None)

    async def trigger_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        self.triggered.append(schedule_id)
        return Result.ok(None)
