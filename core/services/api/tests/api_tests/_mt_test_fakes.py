"""Typed in-memory Port fakes for multi-tenant API router & webhook directory unit tests (zero mocks)."""

from __future__ import annotations

from datetime import datetime

from audit import OperatorAuditEntry, RawEventAudit, RawEventAuditRepositoryPort
from authz import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzReasonCode,
    PlatformCapability,
)
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncRun,
    SyncRunRepositoryPort,
)
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from http_api import (
    AuthenticatedOperator,
    AuthzRuntimePort,
    OpsPage,
    PlatformOpsStorePort,
    ReadinessProbePort,
    WorkflowPipelineContext,
)
from seedwork import DomainError, Result, TransientError
from sharding.domain.context import current_tenant_context
from webhooks import WebhookEndpoint, WebhookEndpointRepositoryPort, WebhookEventRoute


class StubReadinessProbe(ReadinessProbePort):
    def __init__(self, *, ready: bool) -> None:
        self.ready = ready

    async def ping(self) -> bool:
        return self.ready


class StubAuthzRuntime(AuthzRuntimePort):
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
            required_capability,
            resource_type,
            resource_id,
            org_unit_id,
            client_ip,
            isolation_scope,
            required_root_org_unit_id,
            requested_tenant_id,
        )
        return Result.ok(mt_operator("acme"))


class StubOpsStore(PlatformOpsStorePort):
    def __init__(self, *, fail_audit: bool = False) -> None:
        self.fail_audit = fail_audit
        self.entries: list[OperatorAuditEntry] = []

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
        if self.fail_audit:
            return Result.fail(TransientError(code="AUDIT_DB_DOWN", message="audit failed"))
        self.entries.append(entry)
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
        return OpsPage(items=(), total_count=0)

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        _ = (workflow_id, workflow_type)
        return WorkflowPipelineContext()


class TenantIsolatedWebhookRepo(WebhookEndpointRepositoryPort):
    def __init__(self) -> None:
        self.endpoints_by_tenant: dict[str, dict[str, WebhookEndpoint]] = {}
        self.observed_ingress_tenants: list[str] = []

    def _bucket(self) -> dict[str, WebhookEndpoint]:
        ctx = current_tenant_context()
        tid = ctx.tenant_id if ctx is not None else "__dedicated__"
        return self.endpoints_by_tenant.setdefault(tid, {})

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        _ = bound_connection_id
        return tuple(self._bucket().values())

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        return self._bucket().get(endpoint_id)

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        ctx = current_tenant_context()
        if ctx is not None:
            self.observed_ingress_tenants.append(ctx.tenant_id)
        for ep in self._bucket().values():
            if ep.endpoint_slug == endpoint_slug:
                return ep
        return None

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        self._bucket()[endpoint.id] = endpoint
        return Result.ok(endpoint)

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._bucket().pop(endpoint_id, None) is not None)

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        return Result.ok(route)

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        _ = (endpoint_id, route_id)
        return Result.ok(False)


class NullRawEventRepo(RawEventAuditRepositoryPort):
    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        _ = event_id
        return None

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        _ = payload_sha256
        return None

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        return Result.ok(event)


class NullConnectionRepo(ConnectionRepositoryPort):
    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return ()

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        _ = connection_id
        return None

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        _ = slug
        return None

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        _ = connection_id
        return Result.ok(False)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        _ = connection_id
        return ()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        _ = entity_id
        return None

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        return Result.fail(TransientError(code="UNSUPPORTED", message="unused"))

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        _ = entity_id
        return Result.ok(False)


class NullSyncRunRepo(SyncRunRepositoryPort):
    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        return Result.ok(run)

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        _ = run_id
        return None

    async def list_runs_by_connection(
        self, connection_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = (connection_id, limit, offset)
        return ()

    async def list_runs_by_entity(
        self, connection_entity_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = (connection_entity_id, limit, offset)
        return ()

    async def list_active_runs_by_entity(self, connection_entity_id: str) -> tuple[SyncRun, ...]:
        _ = connection_entity_id
        return ()

    async def count_runs_by_connection(self, connection_id: str) -> int:
        _ = connection_id
        return 0


def mt_operator(tenant_id: str = "acme") -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject="op-1",
        org_unit_id=f"org_{tenant_id}",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("role_ops",),
        ),
        tenant_id=tenant_id,
        app_slug="platform",
    )
