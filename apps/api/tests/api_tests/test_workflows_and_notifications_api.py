"""SRP API tests for /api/v1/workflows and /api/v1/notifications RBAC, audit-first, IDOR, and routing."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import (
    ApiRuntime,
    AuthenticatedOperator,
    OpsStorePort,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
)
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
    RawEventStatus,
)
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
    PlatformCapability,
    PrincipalContext,
    PrincipalSnapshotDTO,
    ResourceContext,
    RoleAssignmentDTO,
    RoleDefinitionDTO,
    UserStatus,
)
from config import CellSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncMode,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
)
from energy_canonical import (
    CanonicalSyncEntityType,
    ConnectionCategory,
    DeliverySourceRefType,
)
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

from ._fakes import InMemoryOpsStore, OidcTestHarness


class _StubAuthzRuntime:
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
    ) -> Result[AuthenticatedOperator, DomainError]:
        _ = (bearer_token, resource_type, resource_id, client_ip)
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


class _StubOpsStore:
    def __init__(
        self,
        *,
        fail_audit: bool = False,
        pipeline_context: WorkflowPipelineContext | None = None,
    ) -> None:
        self.audits: list[OperatorAuditEntry] = []
        self._fail_audit = fail_audit
        self._pipeline_context = pipeline_context or WorkflowPipelineContext()

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        if self._fail_audit:
            return Result.fail(
                TransientError(code="AUDIT_WRITE_FAILED", message="Audit ledger unavailable.")
            )
        self.audits.append(entry)
        return Result.ok(entry)

    async def get_workflow_pipeline_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = (workflow_id, workflow_type)
        return self._pipeline_context


class _StubWorkflowOps:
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
                    PlatformCapability.OPS_VIEWER,
                    PlatformCapability.OPS_OPERATOR,
                    PlatformCapability.OPS_REPLAY_ADMIN,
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
    assert ops_store.audits[-1].action == PlatformAuditAction.WORKFLOW_CANCEL.value

    term_resp = client.post(
        "/api/v1/workflows/sync/sap/meter:001/terminate",
        json={"reason": "INC-101: emergency terminate"},
        headers={"Authorization": "Bearer tok"},
    )
    assert term_resp.status_code == 200
    assert wf_ops.terminated == [("sync/sap/meter:001", "INC-101: emergency terminate")]
    assert ops_store.audits[-1].action == PlatformAuditAction.WORKFLOW_TERMINATE.value


@pytest.mark.unit
def test_workflow_detail_includes_inbound_outbound_and_batch_records() -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    raw = RawEventAudit.received(
        source_system="landis_gyr",
        event_type="stream:energy.outages.realtime",
        external_dedup_key="batch-xyz",
        payload_sha256="a" * 64,
        payload_bytes=120,
        received_at_utc=now,
        correlation_id="batch-xyz",
        http_status_code=200,
        request_payload_json={"batchId": "batch-xyz", "receivedCount": 1},
        response_payload_json={"processedCount": 1, "status": "NORMALIZED"},
    ).unwrap()
    raw = RawEventAudit(
        id=raw.id,
        source_system=raw.source_system,
        event_type=raw.event_type,
        external_dedup_key=raw.external_dedup_key,
        payload_sha256=raw.payload_sha256,
        payload_bytes=raw.payload_bytes,
        status=RawEventStatus.NORMALIZED,
        received_at_utc=now,
        correlation_id="batch-xyz",
        http_status_code=200,
        request_payload_json=raw.request_payload_json,
        response_payload_json=raw.response_payload_json,
        processed_at_utc=now,
    )
    dlv = DeliveryLedgerEntry(
        id="ig_dlv_wf_1",
        idempotency_key="oms:rt:feeder:FDR-1:xyz",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        status=DeliveryStatus.DELIVERED,
        attempt_count=2,
        payload_sha256="b" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="batch-xyz",
        http_status_code=202,
        external_ack_id="oms-ack-xyz",
        request_payload_json={"clusterRefId": "FDR-1", "count": 1},
        response_payload_json={"ackId": "oms-ack-xyz", "accepted": 1},
    )
    ctx = WorkflowPipelineContext(
        correlation_id="batch-xyz",
        raw_event=raw,
        deliveries=(dlv,),
        batch_records=(
            WorkflowPipelineBatchRecord(
                entity_key="meter_events",
                record_id="ig_mev_1",
                display_key="HES-OUT-1",
                meter_serial="LG-100001",
                summary="FEEDER · FDR-1",
                status="OPEN",
                delivery_status="DELIVERED",
            ),
        ),
    )
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", _StubOpsStore(pipeline_context=ctx)),
            workflow_ops=_StubWorkflowOps(detail_workflow_type="energy.OutageBatchWorkflow"),
        ),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/workflows/stream-outage_telemetry-batch-xyz",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["correlation_id"] == "batch-xyz"
    assert body["raw_event"]["request_payload_json"]["batchId"] == "batch-xyz"
    assert body["raw_event"]["response_payload_json"]["processedCount"] == 1
    assert len(body["deliveries"]) == 1
    assert body["deliveries"][0]["request_payload_json"]["clusterRefId"] == "FDR-1"
    assert body["deliveries"][0]["response_payload_json"]["ackId"] == "oms-ack-xyz"
    assert body["batch_records"][0]["record_id"] == "ig_mev_1"
    assert body["batch_records"][0]["delivery_status"] == "DELIVERED"

    # Fail-closed PII check: non-allowlisted workflow (e.g. ReplayWorkflow) redacts payloads without PII_VIEWER
    pii_app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", _StubOpsStore(pipeline_context=ctx)),
            workflow_ops=_StubWorkflowOps(detail_workflow_type="energy.ReplayWorkflow"),
        ),
    )
    redacted_resp = TestClient(pii_app).get(
        "/api/v1/workflows/replay-sensitive-1",
        headers={"Authorization": "Bearer tok"},
    )
    assert redacted_resp.status_code == 200
    redacted_body = redacted_resp.json()
    assert redacted_body["raw_event"]["request_payload_json"] is None
    assert redacted_body["deliveries"][0]["request_payload_json"] is None


@pytest.mark.unit
def test_workflow_catalog_and_enriched_sync_names_and_schedules() -> None:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
    conn = ConnectionSpec.create(
        slug="sap-isu-prod",
        name="SAP IS-U",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()
    ent = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Consumer",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
        now_utc=now,
    ).unwrap()
    sched_id = f"sync-sched-{conn.id}-{ent.id}"

    class _StubConnRepo:
        async def list_connections(self) -> tuple[ConnectionSpec, ...]:
            return (conn,)

        async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
            return (ent,)

    class _RichWorkflowOps(_StubWorkflowOps):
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
            _ = (status, task_queue, workflow_id_prefix, page_size, next_page_token)
            all_items = (
                WorkflowExecutionSummary(
                    workflow_id=f"sync:{conn.id}:{ent.id}:ig_run_0001",
                    run_id="run-sync-1",
                    workflow_type="energy.ConnectionEntitySyncWorkflow",
                    status=WorkflowExecutionStatus.COMPLETED,
                    task_queue="default",
                    start_time_utc=now,
                    close_time_utc=now,
                    execution_duration_ms=220,
                    history_length=12,
                ),
                WorkflowExecutionSummary(
                    workflow_id="stream-outage_telemetry-4f2ade5042",
                    run_id="run-out-1",
                    workflow_type="energy.OutageBatchWorkflow",
                    status=WorkflowExecutionStatus.COMPLETED,
                    task_queue="critical",
                    start_time_utc=now,
                    close_time_utc=now,
                    execution_duration_ms=600,
                    history_length=11,
                ),
            )
            if workflow_types is not None and not workflow_types:
                return Result.fail(
                    ValidationError(
                        code="INVALID_WORKFLOW_FILTER",
                        message="workflow_types filter must be non-empty.",
                    )
                )
            allowed_types = set(workflow_types) if workflow_types is not None else None
            filtered = tuple(
                i
                for i in all_items
                if (workflow_type is None or i.workflow_type == workflow_type)
                and (allowed_types is None or i.workflow_type in allowed_types)
            )
            return Result.ok(WorkflowExecutionPage(items=filtered, next_page_token=None))

        async def list_schedules(
            self, *, page_size: int = 25, next_page_token: str | None = None
        ) -> Result[WorkflowSchedulePage, DomainError]:
            _ = (page_size, next_page_token)
            return Result.ok(
                WorkflowSchedulePage(
                    items=(
                        WorkflowScheduleSummary(
                            schedule_id=sched_id,
                            workflow_type="energy.ConnectionEntitySyncWorkflow",
                            paused=False,
                            notes=None,
                            cadence_label="Every 15m",
                            next_action_utc=now,
                            recent_action_count=4,
                        ),
                    ),
                    next_page_token=None,
                )
            )

    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", _StubOpsStore()),
            workflow_ops=_RichWorkflowOps(),
            connection_repo=cast("ConnectionRepositoryPort", _StubConnRepo()),
        ),
    )
    client = TestClient(app)
    headers = {"Authorization": "Bearer tok"}

    catalog = client.get("/api/v1/workflows/catalog", headers=headers)
    assert catalog.status_code == 200
    catalog_by_type = {item["workflow_type"]: item for item in catalog.json()["items"]}
    assert catalog_by_type["energy.OutageBatchWorkflow"]["display_name"] == (
        "Real-Time Outage Processing"
    )
    assert catalog_by_type["energy.OutageBatchWorkflow"]["latest_run_status"] == "COMPLETED"

    runs = client.get("/api/v1/workflows", headers=headers)
    assert runs.status_code == 200
    items = runs.json()["items"]
    assert items[0]["display_name"] == "SAP IS-U → Consumer"
    assert items[0]["category"] == "CONNECTION_SYNC"
    assert items[0]["trigger_label"] == "Manual"
    assert items[1]["display_name"] == "Real-Time Outage Processing"
    assert items[1]["category"] == "BUSINESS"
    assert items[1]["trigger_label"] == "Stream"

    business_only = client.get("/api/v1/workflows?category=BUSINESS", headers=headers)
    assert business_only.status_code == 200
    assert [i["workflow_type"] for i in business_only.json()["items"]] == [
        "energy.OutageBatchWorkflow"
    ]

    schedules = client.get("/api/v1/workflows/schedules", headers=headers)
    assert schedules.status_code == 200
    assert schedules.json()["items"][0]["display_name"] == "SAP IS-U → Consumer"
    assert schedules.json()["items"][0]["category"] == "CONNECTION_SYNC"


@pytest.mark.unit
def test_workflow_cancel_rejects_whitespace_reason_before_mutation() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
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
    assert ops_store.audits[0].action == PlatformAuditAction.SCHEDULE_TRIGGER.value


@pytest.mark.unit
def test_workflow_terminate_forbids_operator_without_replay_admin() -> None:
    wf_ops = _StubWorkflowOps()
    ops_store = _StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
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
                {PlatformCapability.OPS_VIEWER}, roles=("role_ops_viewer",)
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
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
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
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
    assert ops_store.audits[-1].action == PlatformAuditAction.NOTIFICATION_DELIVERY_RETRY.value


@pytest.mark.unit
def test_notification_test_send_returns_202_with_audit() -> None:
    ops_store = _StubOpsStore()
    admin = _StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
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
    assert ops_store.audits[-1].action == PlatformAuditAction.NOTIFICATION_TEST_SEND.value


@pytest.mark.unit
def test_notifications_endpoints_fail_closed_when_unconfigured() -> None:
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=_StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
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
                deny_capabilities=frozenset({PlatformCapability.OPS_OPERATOR.value}),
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
                token_scopes=(PlatformCapability.OPS_OPERATOR.value,),
                bound_org_unit_id="opco_root",
            ),
            target_org_unit_id="opco_root",
            action=PlatformCapability.OPS_OPERATOR.value,
            resource=ResourceContext(resource_type="workflow", resource_id="wf-1"),
        )
    )
    assert decision.is_allowed is False
    assert decision.reason_code is AuthzReasonCode.DENIED_EXPLICIT_POLICY
    assert "role_svc_restricted" in decision.effective_role_ids


@pytest.mark.unit
def test_delivery_detail_enforces_fail_closed_pii_visibility_and_audit() -> None:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    service_order_dlv = DeliveryLedgerEntry(
        id="ig_dlv_so_pii_1",
        idempotency_key="sap:so:pii-1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="SO-1",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="c" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="corr-so-1",
        http_status_code=200,
        external_ack_id="sap-ack-1",
        request_payload_json={"customerName": "Jane Doe", "orderId": "SO-1"},
        response_payload_json={"status": "ACCEPTED"},
    )
    outage_dlv = DeliveryLedgerEntry(
        id="ig_dlv_out_tel_1",
        idempotency_key="oms:out:tel-1",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT,
        source_ref_id="ig_mev_1",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="d" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="corr-out-1",
        http_status_code=202,
        external_ack_id="oms-ack-1",
        request_payload_json={"outages": [{"outageId": "ig_mev_1"}]},
        response_payload_json={"ackId": "oms-ack-1"},
    )
    ops_store.deliveries[service_order_dlv.id] = service_order_dlv
    ops_store.deliveries[outage_dlv.id] = outage_dlv

    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
        ),
    )
    client = TestClient(app)
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}
    pii_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    # 404 on unknown delivery
    assert (
        client.get("/api/v1/deliveries/ig_dlv_missing", headers=viewer_headers).status_code == 404
    )

    # Non-telemetry SERVICE_ORDER delivery redacted for OPS_VIEWER without PII_VIEWER
    redacted = client.get(f"/api/v1/deliveries/{service_order_dlv.id}", headers=viewer_headers)
    assert redacted.status_code == 200
    assert redacted.json()["request_payload_json"] is None
    assert redacted.json()["response_payload_json"] is None

    # Unredacted for PII_VIEWER with mandatory PII_RECORD_VIEW audit entry
    unredacted = client.get(f"/api/v1/deliveries/{service_order_dlv.id}", headers=pii_headers)
    assert unredacted.status_code == 200
    assert unredacted.json()["request_payload_json"]["orderId"] == "SO-1"
    assert any(
        a.action == PlatformAuditAction.PII_RECORD_VIEW.value for a in ops_store.audit_entries
    )

    # Telemetry METER_EVENT delivery remains visible to OPS_VIEWER
    tel_resp = client.get(f"/api/v1/deliveries/{outage_dlv.id}", headers=viewer_headers)
    assert tel_resp.status_code == 200
    assert tel_resp.json()["request_payload_json"]["outages"][0]["outageId"] == "ig_mev_1"
