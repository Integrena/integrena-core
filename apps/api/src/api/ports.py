"""Hexagonal Ports and immutable boundary DTOs for the Pure HTTP Operations Cockpit API."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Protocol

from audit import (
    OperatorAuditEntry,
    RawEventAudit,
    RawEventAuditRepositoryPort,
)
from authz import ActorType, AuthzDecision, PlatformCapability
from connections import (
    ConnectionRepositoryPort,
    EntityDiscoveryPort,
    PipelineGraphSpec,
    SyncRunRepositoryPort,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
)
from energy_ami import SilverReadingsQueryPort
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    Consumer,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterHesBinding,
    OpsHealthMetricsSnapshot,
    OrphanCheckSummary,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from entity_map import GlobalEntityMapEntry
from http_client import OAuth2TokenManagerPort, OAuth2TokenStorePort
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
)
from plugins.api import ApiPluginBundle, compose_api_plugin_bundle
from policies import PolicyRepositoryPort, PolicyTypeRegistry
from replay import ReplayCoordinatorPort
from secret_store import SecretProviderPort
from security import SsrfPolicy
from seedwork import DomainError, JsonDict, Result
from storage import ObjectStoragePort
from strace import TraceLineageItemDTO
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
)
from webhooks import WebhookEndpointRepositoryPort


class CircuitBreakerState(StrEnum):
    """Canonical HTTP circuit breaker state reported by endpoint health probes."""

    CLOSED = "CLOSED"
    HALF_OPEN = "HALF_OPEN"
    OPEN = "OPEN"


class CertExpiryStatus(StrEnum):
    """X.509 mTLS certificate health state (30d warning / 7d critical / expired)."""

    HEALTHY = "HEALTHY"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"
    EXPIRED = "EXPIRED"
    NOT_CONFIGURED = "NOT_CONFIGURED"
    ERROR = "ERROR"


class DataExplorerEntityKey(StrEnum):
    """Schema-driven Canonical Data Explorer plural entity route keys."""

    CONSUMERS = "consumers"
    PREMISES = "premises"
    SERVICE_POINTS = "service_points"
    METER_ASSETS = "meter_assets"
    METER_HES_BINDINGS = "meter_hes_bindings"
    GRID_TOPOLOGY = "grid_topology"
    SERVICE_ORDERS = "service_orders"
    WORK_ORDERS = "work_orders"
    METER_EVENTS = "meter_events"
    DEVICE_COMMANDS = "device_commands"
    INTERVAL_READINGS = "interval_readings"


class PiiVisibilityMode(StrEnum):
    """Explicit PII rendering strategy resolved from operator capability."""

    MASKED = "MASKED"
    UNMASKED = "UNMASKED"


@dataclass(frozen=True)
class OpsPage[TItem]:
    """Paginated read-only result returned by OpsStorePort list queries."""

    items: tuple[TItem, ...]
    total_count: int


@dataclass(frozen=True)
class LineageDbSnapshot:
    """Single-session consistent DB snapshot returned for <2s global lineage search."""

    meter_asset: MeterAsset | None = None
    service_point: ServicePoint | None = None
    hes_binding: MeterHesBinding | None = None
    grid_topology: GridTopology | None = None
    batches: tuple[BatchManifest, ...] = ()
    extraction_job: ExtractionJob | None = None
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    meter_events: tuple[MeterEvent, ...] = ()
    service_order: ServiceOrder | None = None
    work_order: WorkOrder | None = None
    traces: tuple[TraceLineageItemDTO, ...] = ()


@dataclass(frozen=True)
class RecordDetailSnapshot:
    """Single-session consistent 4-stage snapshot for a Customer Support Data Explorer record."""

    entity_type: str
    record_id: str
    consumer: Consumer | None = None
    premise: Premise | None = None
    service_point: ServicePoint | None = None
    meter_asset: MeterAsset | None = None
    hes_binding: MeterHesBinding | None = None
    grid_topology: GridTopology | None = None
    service_order: ServiceOrder | None = None
    work_order: WorkOrder | None = None
    meter_event: MeterEvent | None = None
    device_command: DeviceCommand | None = None
    device_command_batch: DeviceCommandBatch | None = None
    raw_event: RawEventAudit | None = None
    batches: tuple[BatchManifest, ...] = ()
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    gem_entries: tuple[GlobalEntityMapEntry, ...] = ()
    traces: tuple[TraceLineageItemDTO, ...] = ()
    workflow_id: str | None = None


@dataclass(frozen=True)
class WorkflowPipelineBatchRecord:
    """Normalized record summary processed inside one batch/workflow execution."""

    entity_key: str
    record_id: str
    display_key: str
    meter_serial: str | None = None
    summary: str | None = None
    status: str | None = None
    delivery_status: str | None = None


@dataclass(frozen=True)
class WorkflowPipelineContext:
    """Single-session batch inbound, outbound delivery, and record context for a workflow run."""

    correlation_id: str | None = None
    raw_event: RawEventAudit | None = None
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    batch_records: tuple[WorkflowPipelineBatchRecord, ...] = ()


@dataclass(frozen=True)
class AuthenticatedOperator:
    """Verified caller identity injected into protected FastAPI routes after Local PDP approval."""

    subject: str
    org_unit_id: str
    actor_type: ActorType
    decision: AuthzDecision
    email: str | None = None
    mfa_verified: bool = False
    client_ip: str | None = None
    roles: tuple[str, ...] = ()

    def audit_context_metadata(self) -> dict[str, str]:
        """Build structured operator context fields recorded on every immutable audit_log row."""
        ctx: dict[str, str] = {
            "org_unit_id": self.org_unit_id,
            "actor_type": self.actor_type.value,
            "mfa_verified": "true" if self.mfa_verified else "false",
        }
        if self.email:
            ctx["email"] = self.email
        if self.client_ip:
            ctx["client_ip"] = self.client_ip
        return ctx


class AuthzRuntimePort(Protocol):
    """Fail-closed authentication + 4-Layer Local PDP authorization runtime port."""

    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]: ...


@dataclass(frozen=True)
class LiveExtractionProgressDto:
    """Real-time Temporal @workflow.query snapshot of an active multi-HES extraction."""

    correlation_id: str
    total_slices: int
    dispatched_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int


class IngressTemporalDispatcherPort(Protocol):
    """Domain-agnostic Temporal dispatcher for unified COMMAND ingress routes (zero api->energy coupling)."""

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]: ...

    async def signal_command_workflow(
        self,
        *,
        workflow_id: str,
        signal_name: str,
        payload: JsonDict,
    ) -> Result[bool, DomainError]: ...


class TemporalOpsPort(Protocol):
    """Outbound port querying live Temporal extraction workflows & triggering audited replays."""

    async def query_extraction_progress(
        self, workflow_id: str
    ) -> Result[LiveExtractionProgressDto | None, DomainError]: ...

    async def trigger_slice_replay(
        self,
        *,
        job_id: str,
        slice_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]: ...

    async def trigger_quarantine_reprocess(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]: ...


class WorkflowOperationsPort(Protocol):
    """Outbound port powering the native /workflows & Schedules Operations Cockpit UI."""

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
    ) -> Result[WorkflowExecutionPage, DomainError]: ...

    async def get_workflow_detail(
        self,
        *,
        workflow_id: str,
        run_id: str | None = None,
    ) -> Result[WorkflowExecutionDetail, DomainError]: ...

    async def cancel_workflow(
        self,
        *,
        workflow_id: str,
        reason: str = "",
        run_id: str | None = None,
    ) -> Result[None, DomainError]: ...

    async def terminate_workflow(
        self,
        *,
        workflow_id: str,
        reason: str,
        run_id: str | None = None,
    ) -> Result[None, DomainError]: ...

    async def list_schedules(
        self,
        *,
        page_size: int = 25,
        next_page_token: str | None = None,
    ) -> Result[WorkflowSchedulePage, DomainError]: ...

    async def pause_schedule(self, *, schedule_id: str, note: str) -> Result[None, DomainError]: ...

    async def unpause_schedule(
        self, *, schedule_id: str, note: str
    ) -> Result[None, DomainError]: ...

    async def trigger_schedule(self, *, schedule_id: str) -> Result[None, DomainError]: ...


class NotificationInboxPort(Protocol):
    """Outbound port for per-user in-app notification inbox queries and state mutations."""

    async def list_inbox(self, query: ListInboxQuery) -> Result[InboxPageDto, DomainError]: ...

    async def unread_count(
        self, *, user_subject: str, user_audiences: Sequence[str]
    ) -> Result[int, DomainError]: ...

    async def mark_read(
        self, command: MarkNotificationReadCommand
    ) -> Result[bool, DomainError]: ...

    async def mark_all_read(
        self, command: MarkAllNotificationsReadCommand
    ) -> Result[MarkAllReadResult, DomainError]: ...

    async def acknowledge(
        self, command: AcknowledgeNotificationCommand
    ) -> Result[bool, DomainError]: ...


class NotificationAdminPort(Protocol):
    """Outbound port for notification route CRUD, delivery log, manual retry, and test sends."""

    async def list_routes(self) -> Result[tuple[NotificationRoute, ...], DomainError]: ...

    async def get_route(self, route_id: str) -> Result[NotificationRoute | None, DomainError]: ...

    def validate_route_command(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[None, DomainError]: ...

    async def create_route(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]: ...

    async def update_route(
        self, route_id: str, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]: ...

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]: ...

    async def list_deliveries(
        self, query: ListDeliveriesQuery
    ) -> Result[DeliveriesPageDto, DomainError]: ...

    async def retry_delivery(self, delivery_id: str) -> Result[str, DomainError]: ...

    async def send_test_notification(
        self, command: SendTestNotificationCommand
    ) -> Result[str, DomainError]: ...


class NotificationPreferencePort(Protocol):
    """Outbound port for per-user notification opt-in/opt-out preferences."""

    async def list_for_user(
        self, user_subject: str
    ) -> Result[tuple[UserNotificationPreference, ...], DomainError]: ...

    async def validate_preference_mutation(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[str, DomainError]: ...

    async def update_preference(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[UserNotificationPreference, DomainError]: ...


class ReplayWorkflowDispatcherPort(Protocol):
    """Outbound port launching durable Temporal workflows for 4-stage pipeline replays."""

    async def trigger_stage_replay(
        self,
        *,
        replay_kind: str,
        target_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        artifact_uri: str | None = None,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]: ...


class ConnectionSyncOrchestratorPort(Protocol):
    """Outbound port managing Temporal Schedules & on-demand Connection Entity Sync workflows."""

    async def upsert_sync_schedule(
        self,
        *,
        schedule_id: str,
        connection_id: str,
        connection_entity_id: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]: ...

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]: ...

    async def trigger_connection_entity_sync(
        self,
        *,
        connection_id: str,
        connection_entity_id: str,
        trigger_type: str,
        correlation_id: str,
        sync_run_id: str | None = None,
        raw_event_audit_id: str | None = None,
        sync_strategy: str | None = None,
    ) -> Result[str, DomainError]: ...

    async def cancel_entity_sync(self, *, workflow_id: str) -> Result[None, DomainError]: ...


@dataclass(frozen=True)
class QuarantineRowDto:
    """Single quarantined interval row enriched with canonical plain-English remediation hint."""

    meter_serial: str
    reason_code: str
    remediation_hint: str
    interval_start_utc: str | None = None
    obis_code: str | None = None
    raw_value: str | None = None
    detail: str | None = None
    raw_byte_offset: int | None = None
    raw_byte_length: int | None = None


@dataclass(frozen=True)
class QuarantinePageResultDto:
    """Paginated Quarantine Workbench response."""

    batch_id: str
    total_count: int
    rows: tuple[QuarantineRowDto, ...]


class QuarantineQueryPort(Protocol):
    """Read-only port reading Quarantine Parquet rows with bounded pagination."""

    async def query_quarantine_rows(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        reason_code: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Result[QuarantinePageResultDto, DomainError]: ...


@dataclass(frozen=True)
class PipelineStageStatusDto:
    """Live per-stage operational metrics merged onto PipelineGraphSpec nodes."""

    stage_id: str
    processed_24h: int = 0
    failed_24h: int = 0
    lag_count: int = 0


@dataclass(frozen=True)
class PipelineWithLiveMetricsDto:
    """Declarative Git-engineered PipelineGraphSpec combined with live stage counters."""

    spec: PipelineGraphSpec
    stage_metrics: tuple[PipelineStageStatusDto, ...] = ()


class PipelineCatalogPort(Protocol):
    """Read-only port returning Git-configured PipelineGraphSpec definitions and live counts."""

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]: ...


@dataclass(frozen=True)
class ConnectionHealthDto:
    """Live endpoint reachability, circuit-breaker state, and X.509 certificate countdown."""

    connection_id: str
    name: str
    vendor: str
    protocol: str
    endpoint_url: str
    reachable: bool
    circuit_state: CircuitBreakerState
    cert_status: CertExpiryStatus
    cert_expires_at_utc: datetime | None = None
    cert_days_remaining: int | None = None
    cert_subject: str | None = None
    detail: str | None = None


class ConnectionHealthPort(Protocol):
    """Read-only port inspecting HES/MDM/SAP/OMS endpoint reachability and mTLS cert expiry."""

    async def list_connection_health(self) -> tuple[ConnectionHealthDto, ...]: ...


class OpsStorePort(Protocol):
    """Operational PostgreSQL persistence & read-model port backing the Operations Cockpit API."""

    async def ping(self) -> bool: ...

    async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot: ...

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]: ...

    async def get_batch_by_id(self, batch_id: str) -> BatchManifest | None: ...

    async def sum_silver_interval_rows(self) -> int: ...

    async def get_entity_catalog_counts(self) -> dict[str, int]: ...

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]: ...

    async def list_extraction_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ExtractionJob]: ...

    async def get_extraction_job_by_id(self, job_id: str) -> ExtractionJob | None: ...

    async def get_extraction_job_with_slices(
        self, job_id: str
    ) -> tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None: ...

    async def get_extraction_slice_by_id(self, slice_id: str) -> ExtractionSlice | None: ...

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
    ) -> OpsPage[DeliveryLedgerEntry]: ...

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None: ...

    async def list_meter_events(
        self,
        *,
        query: str | None = None,
        event_category: MeterEventCategory | str | None = None,
        severity: MeterEventSeverity | str | None = None,
        status: MeterEventStatus | str | None = None,
        hes_vendor: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[MeterEvent]: ...

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot: ...

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterAsset]: ...

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServiceOrder]: ...

    async def list_work_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[WorkOrder]: ...

    async def list_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Consumer]: ...

    async def list_premises(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Premise]: ...

    async def list_service_points(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServicePoint]: ...

    async def list_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterHesBinding]: ...

    async def list_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[GridTopology]: ...

    async def list_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommand]: ...

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]: ...

    async def get_orphan_quality_checks(self) -> tuple[OrphanCheckSummary, ...]: ...

    async def get_record_detail_snapshot(
        self, *, entity_type: str, record_id: str
    ) -> RecordDetailSnapshot | None: ...

    async def get_workflow_pipeline_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext: ...

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]: ...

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
    ) -> OpsPage[OperatorAuditEntry]: ...


@dataclass(frozen=True)
class ApiRuntime:
    """Explicit DI container attached to FastAPI app.state (zero global mutable singletons)."""

    authz_runtime: AuthzRuntimePort | None
    ops_store: OpsStorePort | None = None
    object_storage: ObjectStoragePort | None = None
    replay_coordinator: ReplayCoordinatorPort | None = None
    temporal_ops: TemporalOpsPort | None = None
    workflow_ops: WorkflowOperationsPort | None = None
    notification_inbox: NotificationInboxPort | None = None
    notification_admin: NotificationAdminPort | None = None
    notification_prefs: NotificationPreferencePort | None = None
    quarantine_query: QuarantineQueryPort | None = None
    silver_query: SilverReadingsQueryPort | None = None
    pipeline_catalog: PipelineCatalogPort | None = None
    connection_health: ConnectionHealthPort | None = None
    connection_repo: ConnectionRepositoryPort | None = None
    sync_run_repo: SyncRunRepositoryPort | None = None
    raw_event_repo: RawEventAuditRepositoryPort | None = None
    webhook_endpoint_repo: WebhookEndpointRepositoryPort | None = None
    policy_repo: PolicyRepositoryPort | None = None
    policy_registry: PolicyTypeRegistry | None = None
    disconnect_policy_repo: DisconnectPolicyRepositoryPort | None = None
    device_command_repo: DeviceCommandRepositoryPort | None = None
    discovery_connector: EntityDiscoveryPort | None = None
    sync_orchestrator: ConnectionSyncOrchestratorPort | None = None
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None
    secret_provider: SecretProviderPort | None = None
    oauth2_token_store: OAuth2TokenStorePort | None = None
    oauth2_token_manager: OAuth2TokenManagerPort | None = None
    mtls_dir: Path | None = None
    mtls_configured: bool = False
    allow_http_endpoints: bool = False
    ssrf_policy: SsrfPolicy | None = None
    trusted_proxy_cidrs: tuple[str, ...] = ()
    cell_org_unit_id: str | None = None
    plugin_bundle: ApiPluginBundle | None = None
    extra_metadata: JsonDict = field(default_factory=dict)


_EMPTY_API_PLUGIN_BUNDLE: ApiPluginBundle = compose_api_plugin_bundle(())


def resolve_plugin_bundle(runtime: ApiRuntime) -> ApiPluginBundle:
    """Return the active ApiPluginBundle on runtime or a fail-closed empty platform bundle."""
    return runtime.plugin_bundle if runtime.plugin_bundle is not None else _EMPTY_API_PLUGIN_BUNDLE


_DIRECT_WORKFLOW_ID_PREFIXES: tuple[str, ...] = (
    "stream-",
    "outage-esc:",
    "outage-escalation-sweep:",
    "sched:",
    "cmd:",
    "sync:",
    "replay:",
    "wf-replay-",
    "wf-slice-replay-",
    "wf-quarantine-reprocess-",
    "mdm-extract:",
)


def derive_delivery_workflow_id(entry: DeliveryLedgerEntry) -> str | None:
    """Resolve the originating Temporal workflow_id for a meter-event OMS delivery."""
    corr = entry.correlation_id.strip() if entry.correlation_id else ""
    if not corr:
        return None
    if entry.source_ref_type not in (
        DeliverySourceRefType.METER_EVENT,
        DeliverySourceRefType.METER_EVENT_CLUSTER,
    ):
        return None
    if entry.idempotency_key.startswith("oms:esc:") or corr.startswith(
        _DIRECT_WORKFLOW_ID_PREFIXES
    ):
        return corr
    return f"stream-outage_telemetry-{corr}"
