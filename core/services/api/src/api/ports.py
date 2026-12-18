"""Hexagonal Ports and immutable boundary DTOs for the Pure HTTP Operations Cockpit API."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Protocol

from audit import RawEventAuditRepositoryPort
from connections import (
    ConnectionRepositoryPort,
    EntityDiscoveryPort,
    SyncRunRepositoryPort,
)
from http_api import (
    ApiHostServices,
    AuthenticatedOperator,
    AuthzRuntimePort,
    ConnectionSyncOrchestratorPort,
    IngressTemporalDispatcherPort,
    OpsPage,
    PiiVisibilityMode,
    PipelineCatalogPort,
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
    PlatformOpsStorePort,
    ReplayWorkflowDispatcherPort,
    TemporalWorkflowQueryPort,
    WorkflowOperationsPort,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
)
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
from policies import PolicyRepositoryPort, PolicyTypeRegistry
from replay import ReplayCoordinatorPort
from runtime.catalog import ApiModuleCatalog
from secret_store import SecretProviderPort
from security import SsrfPolicy
from seedwork import DomainError, JsonDict, Result
from storage import ObjectStoragePort
from webhooks import (
    WebhookEndpointRepositoryPort,
    WebhookIngressDirectoryPort,
)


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
    """Read-only port inspecting configured connection reachability and mTLS cert expiry."""

    async def list_connection_health(self) -> tuple[ConnectionHealthDto, ...]: ...


@dataclass(frozen=True)
class ApiRuntime(ApiHostServices):
    """Explicit unified Layer-1 DI container attached solely at ``app.state.api_host``."""

    object_storage: ObjectStoragePort | None = None
    replay_coordinator: ReplayCoordinatorPort | None = None
    workflow_query: TemporalWorkflowQueryPort | None = None
    workflow_ops: WorkflowOperationsPort | None = None
    notification_inbox: NotificationInboxPort | None = None
    notification_admin: NotificationAdminPort | None = None
    notification_prefs: NotificationPreferencePort | None = None
    pipeline_catalog: PipelineCatalogPort | None = None
    connection_health: ConnectionHealthPort | None = None
    connection_repo: ConnectionRepositoryPort | None = None
    sync_run_repo: SyncRunRepositoryPort | None = None
    raw_event_repo: RawEventAuditRepositoryPort | None = None
    webhook_endpoint_repo: WebhookEndpointRepositoryPort | None = None
    webhook_directory: WebhookIngressDirectoryPort | None = None
    ingress_tenant_binder: Callable[[str, str], AbstractContextManager[None]] | None = None
    policy_repo: PolicyRepositoryPort | None = None
    policy_registry: PolicyTypeRegistry | None = None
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
    cell_org_unit_id: str | None = None
    extra_metadata: JsonDict = field(default_factory=dict)


def resolve_module_catalog(runtime: ApiRuntime) -> ApiModuleCatalog:
    """Return the active ApiModuleCatalog on runtime or a fail-closed platform-only catalog."""
    return runtime.resolved_module_catalog()


__all__ = [
    "ApiHostServices",
    "ApiRuntime",
    "AuthenticatedOperator",
    "AuthzRuntimePort",
    "CertExpiryStatus",
    "CircuitBreakerState",
    "ConnectionHealthDto",
    "ConnectionHealthPort",
    "ConnectionSyncOrchestratorPort",
    "IngressTemporalDispatcherPort",
    "NotificationAdminPort",
    "NotificationInboxPort",
    "NotificationPreferencePort",
    "OpsPage",
    "PiiVisibilityMode",
    "PipelineCatalogPort",
    "PipelineStageStatusDto",
    "PipelineWithLiveMetricsDto",
    "PlatformOpsStorePort",
    "ReplayWorkflowDispatcherPort",
    "TemporalWorkflowQueryPort",
    "WorkflowOperationsPort",
    "WorkflowPipelineBatchRecord",
    "WorkflowPipelineContext",
    "resolve_module_catalog",
]
