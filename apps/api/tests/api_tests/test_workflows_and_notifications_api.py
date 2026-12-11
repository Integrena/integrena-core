"""SRP API tests for /api/v1/workflows and /api/v1/notifications RBAC, audit-first, IDOR, and routing."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime, AuthenticatedOperator, OpsStorePort
from authz import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzReasonCode,
    AuthzRequest,
    HybridLocalAuthorizationEngine,
    InMemoryAuthzDirectory,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    MembershipDTO,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PrincipalContext,
    PrincipalSnapshotDTO,
    ResourceContext,
    RoleAssignmentDTO,
    RoleDefinitionDTO,
    UserStatus,
    UtilityCapability,
)
from canonical import OperatorAuditAction, OperatorAuditEntry
from config import CellSettings
from notification import (
    AcknowledgeNotificationCommand,
    DeliveriesPageDto,
    InboxPageDto,
    ListDeliveriesQuery,
    ListInboxQuery,
    MarkAllNotificationsReadCommand,
    MarkAllReadResult,
    MarkNotificationReadCommand,
    NotificationRoute,
    SendTestNotificationCommand,
    UpdateUserPreferenceCommand,
    UpsertNotificationRouteCommand,
    UserNotificationPreference,
    validate_route_channel_config,
)
from seedwork import (
    AuthorizationError,
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)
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


class _StubAuthzRuntime:
    def __init__(
        self,
        allowed_caps: set[UtilityCapability],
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
        required_capability: UtilityCapability,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        _ = (bearer_token, resource_type, resource_id, client_ip)
        if required_capability not in self._allowed:
            return Result.fail(
                AuthorizationError(
                    code="DENIED_MISSING_CAPABILITY",
                    message=f"Missing capability {required_capability.value}",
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


class _StubOpsStore:
    def __init__(self, *, fail_audit: bool = False) -> None:
        self.audits: list[OperatorAuditEntry] = []
        self._fail_audit = fail_audit

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        if self._fail_audit:
            return Result.fail(
                TransientError(code="AUDIT_WRITE_FAILED", message="Audit ledger unavailable.")
            )
        self.audits.append(entry)
        return Result.ok(entry)


class _StubWorkflowOps:
    def __init__(self) -> None:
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
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        page_size: int = 25,
        next_page_token: str | None = None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        _ = (status, workflow_type, task_queue, workflow_id_prefix, page_size, next_page_token)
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
                    workflow_type="energy.ReplayWorkflow",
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
                        name="energy.ReplayWorkflow",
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


class _StubInboxPort:
    def __init__(self) -> None:
        self.last_audiences: tuple[str, ...] = ()

    async def list_inbox(self, query: ListInboxQuery) -> Result[InboxPageDto, DomainError]:
        self.last_audiences = query.user_audiences
        return Result.ok(InboxPageDto(items=(), total=0, unread_count=2))

    async def unread_count(
        self, *, user_subject: str, user_audiences: Sequence[str]
    ) -> Result[int, DomainError]:
        _ = user_subject
        self.last_audiences = tuple(user_audiences)
        return Result.ok(2)

    async def mark_read(self, command: MarkNotificationReadCommand) -> Result[bool, DomainError]:
        self.last_audiences = command.user_audiences
        if command.notification_id == "ntf_other_user":
            return Result.fail(NotFoundError(code="NOTIFICATION_NOT_FOUND", message="Not visible."))
        return Result.ok(True)

    async def mark_all_read(
        self, command: MarkAllNotificationsReadCommand
    ) -> Result[MarkAllReadResult, DomainError]:
        self.last_audiences = command.user_audiences
        return Result.ok(MarkAllReadResult(marked_count=2, unread_count=1))

    async def acknowledge(
        self, command: AcknowledgeNotificationCommand
    ) -> Result[bool, DomainError]:
        self.last_audiences = command.user_audiences
        return Result.ok(True)


class _StubPrefsPort:
    def __init__(self) -> None:
        self.updated: list[UpdateUserPreferenceCommand] = []

    async def list_for_user(
        self, user_subject: str
    ) -> Result[tuple[UserNotificationPreference, ...], DomainError]:
        _ = user_subject
        return Result.ok(())

    async def validate_preference_mutation(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[str, DomainError]:
        cleaned = command.event_type.strip()
        if not cleaned or len(cleaned) > 128:
            return Result.fail(
                ValidationError(code="INVALID_EVENT_TYPE", message="Invalid event_type.")
            )
        if cleaned == "energy.outage.escalated" and not command.enabled:
            return Result.fail(
                ConflictError(code="NON_SUPPRESSIBLE_ALERT_LOCKED", message="Locked by policy.")
            )
        return Result.ok(cleaned)

    async def update_preference(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[UserNotificationPreference, DomainError]:
        check = await self.validate_preference_mutation(command)
        if check.is_err:
            return Result.fail(check.unwrap_err())
        self.updated.append(command)
        return Result.ok(
            UserNotificationPreference(
                user_subject=command.user_subject,
                event_type=check.unwrap(),
                channel=command.channel,
                enabled=command.enabled,
                updated_at=datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC),
            )
        )


class _StubAdminPort:
    def __init__(self, existing_routes: dict[str, NotificationRoute] | None = None) -> None:
        self.routes: dict[str, NotificationRoute] = dict(existing_routes or {})
        self.created: list[UpsertNotificationRouteCommand] = []
        self.deleted: list[str] = []
        self.retried: list[str] = []
        self.tested: list[SendTestNotificationCommand] = []

    async def list_routes(self) -> Result[tuple[NotificationRoute, ...], DomainError]:
        return Result.ok(tuple(self.routes.values()))

    async def get_route(self, route_id: str) -> Result[NotificationRoute | None, DomainError]:
        return Result.ok(self.routes.get(route_id))

    def validate_route_command(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[None, DomainError]:
        if not command.name.strip() or not command.event_type.strip():
            return Result.fail(
                ValidationError(code="INVALID_NOTIFICATION_ROUTE", message="Missing name/event.")
            )
        return validate_route_channel_config(
            channel=command.channel,
            endpoint_url=command.endpoint_url,
            secret_ref=command.secret_ref,
            channel_config=command.channel_config,
            cooldown_seconds=command.cooldown_seconds,
        )

    async def create_route(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        self.created.append(command)
        route = NotificationRoute(
            id=command.route_id or "nrt_created",
            name=command.name,
            event_type=command.event_type,
            channel=command.channel,
            min_severity=command.min_severity,
            target_audiences=command.target_audiences,
        )
        self.routes[route.id] = route
        return Result.ok(route)

    async def update_route(
        self, route_id: str, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        if route_id not in self.routes:
            return Result.fail(
                NotFoundError(code="NOTIFICATION_ROUTE_NOT_FOUND", message=f"Missing {route_id}")
            )
        route = NotificationRoute(
            id=route_id,
            name=command.name,
            event_type=command.event_type,
            channel=command.channel,
            min_severity=command.min_severity,
            target_audiences=command.target_audiences,
        )
        self.routes[route_id] = route
        return Result.ok(route)

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]:
        if route_id not in self.routes:
            return Result.fail(
                NotFoundError(code="NOTIFICATION_ROUTE_NOT_FOUND", message=f"Missing {route_id}")
            )
        del self.routes[route_id]
        self.deleted.append(route_id)
        return Result.ok(True)

    async def list_deliveries(
        self, query: ListDeliveriesQuery
    ) -> Result[DeliveriesPageDto, DomainError]:
        _ = query
        return Result.ok(DeliveriesPageDto(items=(), total=0))

    async def retry_delivery(self, delivery_id: str) -> Result[str, DomainError]:
        if delivery_id == "ndl_delivered":
            return Result.fail(
                ConflictError(code="NOTIFICATION_DELIVERY_NOT_RETRYABLE", message="Already sent.")
            )
        self.retried.append(delivery_id)
        return Result.ok(f"ntf-retry-{delivery_id}")

    async def send_test_notification(
        self, command: SendTestNotificationCommand
    ) -> Result[str, DomainError]:
        self.tested.append(command)
        return Result.ok("ntf-test-wf")


@pytest.mark.unit
def test_workflows_slash_id_supports_detail_cancel_terminate() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime(
                {
                    UtilityCapability.OPS_VIEWER,
                    UtilityCapability.OPS_OPERATOR,
                    UtilityCapability.OPS_REPLAY_ADMIN,
                }
            ),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)

    detail_resp = client.get(
        "/api/v1/workflows/sync/sap/meter:001", headers={"Authorization": "Bearer tok"}
    )
    assert detail_resp.status_code == 200
    assert detail_resp.json()["summary"]["workflow_id"] == "sync/sap/meter:001"

    cancel_resp = client.post(
        "/api/v1/workflows/sync/sap/meter:001/cancel",
        json={"reason": "INC-100: operator halt"},
        headers={"Authorization": "Bearer tok"},
    )
    assert cancel_resp.status_code == 200
    assert wf_ops.canceled == [("sync/sap/meter:001", "INC-100: operator halt")]
    assert ops_store.audits[-1].action == OperatorAuditAction.WORKFLOW_CANCEL.value

    term_resp = client.post(
        "/api/v1/workflows/sync/sap/meter:001/terminate",
        json={"reason": "INC-101: emergency terminate"},
        headers={"Authorization": "Bearer tok"},
    )
    assert term_resp.status_code == 200
    assert wf_ops.terminated == [("sync/sap/meter:001", "INC-101: emergency terminate")]
    assert ops_store.audits[-1].action == OperatorAuditAction.WORKFLOW_TERMINATE.value


@pytest.mark.unit
def test_workflow_cancel_rejects_whitespace_reason_before_mutation() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/cancel",
        json={"reason": "        "},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 422
    assert wf_ops.canceled == []
    assert ops_store.audits == []


@pytest.mark.unit
def test_workflow_cancel_rejects_invalid_run_id_before_audit() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/cancel",
        json={"reason": "INC-200: invalid run id", "run_id": "bad run/id!"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "INVALID_RUN_ID"
    assert wf_ops.canceled == []
    assert ops_store.audits == []


@pytest.mark.unit
def test_workflow_cancel_fails_closed_when_audit_write_fails() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore(fail_audit=True)
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/cancel",
        json={"reason": "INC-555: graceful stop"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 503
    assert wf_ops.canceled == []


@pytest.mark.unit
def test_schedule_get_control_path_returns_405_with_allow_post() -> None:
    wf_ops = _StubWorkflowOps()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_VIEWER}),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/workflows/schedules/sched-1/pause",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 405
    assert resp.headers.get("allow") == "POST"


@pytest.mark.unit
def test_workflow_get_cancel_path_returns_405_with_allow_post() -> None:
    wf_ops = _StubWorkflowOps()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_VIEWER}),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/workflows/wf-1/cancel",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 405
    assert resp.headers.get("allow") == "POST"


@pytest.mark.unit
def test_workflow_post_schedules_cancel_path_returns_404() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/schedules/sched-1/cancel",
        json={"reason": "INC-300: wrong path"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert wf_ops.canceled == []
    assert ops_store.audits == []


@pytest.mark.unit
def test_schedule_trigger_audits_before_executing() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/schedules/sched-1/trigger",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 202
    assert wf_ops.triggered == ["sched-1"]
    assert len(ops_store.audits) == 1
    assert ops_store.audits[0].action == OperatorAuditAction.SCHEDULE_TRIGGER.value


@pytest.mark.unit
def test_workflow_terminate_forbids_operator_without_replay_admin() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/terminate",
        json={"reason": "Emergency incident stop"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 403
    assert wf_ops.terminated == []


@pytest.mark.unit
def test_notifications_mark_read_enforces_audience_isolation() -> None:
    inbox = _StubInboxPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime(
                {UtilityCapability.OPS_VIEWER}, roles=("role_ops_viewer",)
            ),
            notification_inbox=inbox,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/ntf_other_user/read",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert "role_ops_viewer" in inbox.last_audiences


@pytest.mark.unit
def test_notifications_preference_enforces_non_suppressible_lock() -> None:
    ops_store = _StubOpsStore()
    prefs = _StubPrefsPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_prefs=prefs,
        ),
    )
    client = TestClient(app)
    locked = client.put(
        "/api/v1/notifications/preferences",
        json={"event_type": "energy.outage.escalated", "channel": "IN_APP", "enabled": False},
        headers={"Authorization": "Bearer tok"},
    )
    assert locked.status_code == 409
    assert ops_store.audits == []
    assert prefs.updated == []


@pytest.mark.unit
def test_notifications_preference_audits_before_mutating_within_128_chars() -> None:
    ops_store = _StubOpsStore()
    prefs = _StubPrefsPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_prefs=prefs,
        ),
    )
    client = TestClient(app)
    long_event = "e" * 128
    resp = client.put(
        "/api/v1/notifications/preferences",
        json={"event_type": long_event, "channel": "LOCAL_SINK", "enabled": False},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    assert len(ops_store.audits) == 1
    assert ops_store.audits[0].resource_id == long_event
    assert len(ops_store.audits[0].resource_id) <= 128
    assert ops_store.audits[0].metadata["channel"] == "LOCAL_SINK"


@pytest.mark.unit
def test_notification_route_create_fails_closed_when_audit_fails() -> None:
    ops_store = _StubOpsStore(fail_audit=True)
    admin = _StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/routes",
        json={
            "name": "Ops Alerts",
            "event_type": "energy.sync.failed",
            "channel": "IN_APP",
            "min_severity": "WARNING",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 503
    assert admin.created == []


@pytest.mark.unit
def test_notification_route_delete_returns_404_without_audit_when_missing() -> None:
    ops_store = _StubOpsStore()
    admin = _StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.delete(
        "/api/v1/notifications/routes/nrt_missing",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert ops_store.audits == []


@pytest.mark.unit
def test_notifications_update_unknown_route_returns_404() -> None:
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=_StubAdminPort(),
        ),
    )
    client = TestClient(app)
    resp = client.put(
        "/api/v1/notifications/routes/nrt_unknown",
        json={
            "name": "Missing",
            "event_type": "energy.sync.failed",
            "channel": "IN_APP",
            "min_severity": "WARNING",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert ops_store.audits == []


@pytest.mark.unit
def test_notification_delivery_retry_returns_202_with_audit() -> None:
    ops_store = _StubOpsStore()
    admin = _StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/deliveries/ndl_failed_1/retry",
        json={"reason": "INC-444: downstream recovered"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 202
    assert admin.retried == ["ndl_failed_1"]
    assert ops_store.audits[-1].action == OperatorAuditAction.NOTIFICATION_DELIVERY_RETRY.value


@pytest.mark.unit
def test_notification_test_send_returns_202_with_audit() -> None:
    ops_store = _StubOpsStore()
    admin = _StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/test",
        json={
            "event_type": "energy.sync.failed",
            "severity": "HIGH",
            "title": "Smoke test",
            "summary": "Verify Slack route",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 202
    assert len(admin.tested) == 1
    assert ops_store.audits[-1].action == OperatorAuditAction.NOTIFICATION_TEST_SEND.value


@pytest.mark.unit
def test_notifications_endpoints_fail_closed_when_unconfigured() -> None:
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({UtilityCapability.OPS_VIEWER}),
        ),
    )
    client = TestClient(app)
    resp = client.get("/api/v1/notifications/unread-count", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "NOTIFICATION_SERVICE_UNAVAILABLE"


@pytest.mark.unit
async def test_m2m_service_account_honors_role_targeted_explicit_deny() -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    directory = InMemoryAuthzDirectory(
        org_units=(
            OrgUnitNodeDTO(
                org_unit_id="opco_root",
                name="OpCo Root",
                level=OrgUnitLevel.OPERATING_COMPANY,
                hierarchy_path="opco_root",
            ),
        ),
        roles=(
            RoleDefinitionDTO(
                role_id="role_svc_restricted",
                name="Restricted Service Role",
                capabilities=frozenset(),
                deny_capabilities=frozenset({UtilityCapability.OPS_OPERATOR.value}),
            ),
        ),
        principals=(
            PrincipalSnapshotDTO(
                user_id="svc_scheduler",
                status=UserStatus.ACTIVE,
                memberships=(MembershipDTO(org_unit_id="opco_root"),),
                role_assignments=(
                    RoleAssignmentDTO(role_id="role_svc_restricted", org_unit_id="opco_root"),
                ),
            ),
        ),
    )
    engine = HybridLocalAuthorizationEngine(
        directory=directory,
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=L1LruPrincipalCache(),
        clock=lambda: now,
    )
    decision = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_scheduler",
                actor_type=ActorType.SERVICE_ACCOUNT,
                token_scopes=(UtilityCapability.OPS_OPERATOR.value,),
                bound_org_unit_id="opco_root",
            ),
            target_org_unit_id="opco_root",
            action=UtilityCapability.OPS_OPERATOR.value,
            resource=ResourceContext(resource_type="workflow", resource_id="wf-1"),
        )
    )
    assert decision.is_allowed is False
    assert decision.reason_code is AuthzReasonCode.DENIED_EXPLICIT_POLICY
    assert "role_svc_restricted" in decision.effective_role_ids
