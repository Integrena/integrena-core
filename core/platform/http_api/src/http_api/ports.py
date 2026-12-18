"""Layer-1 HTTP API runtime ports and generic Temporal operational ports."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from audit import OperatorAuditEntry, RawEventAudit
from authz import ActorType, AuthzDecision, PlatformCapability
from connections import PipelineGraphSpec
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from seedwork import DomainError, JsonDict, JsonValue, Result
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
)


class PiiVisibilityMode(StrEnum):
    """Explicit PII rendering strategy resolved from operator capability."""

    MASKED = "MASKED"
    UNMASKED = "UNMASKED"


@dataclass(frozen=True)
class OpsPage[TItem]:
    """Paginated read-only result returned by operational store list queries."""

    items: tuple[TItem, ...]
    total_count: int


@dataclass(frozen=True)
class WorkflowPipelineBatchRecord:
    """Normalized record summary processed inside one batch or workflow execution."""

    entity_key: str
    record_id: str
    display_key: str
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None
    delivery_status: str | None = None


@dataclass(frozen=True)
class WorkflowPipelineContext:
    """Single-session inbound, outbound delivery, and record context for a workflow run."""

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
    tenant_id: str | None = None
    app_slug: str | None = None

    def audit_context_metadata(self) -> dict[str, str]:
        """Build structured operator context fields recorded on every immutable audit_log row."""
        ctx: dict[str, str] = {
            "org_unit_id": self.org_unit_id,
            "actor_type": self.actor_type.value,
            "mfa_verified": "true" if self.mfa_verified else "false",
        }
        if self.tenant_id:
            ctx["tenant_id"] = self.tenant_id
        if self.email:
            ctx["email"] = self.email
        if self.client_ip:
            ctx["client_ip"] = self.client_ip
        return ctx


type TenantContextBinderFn = Callable[[AuthenticatedOperator], AbstractContextManager[None]]


class ReadinessProbePort(Protocol):
    """Tenant-free readiness probe checking infrastructure database/pool reachability."""

    async def ping(self) -> bool: ...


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
        isolation_scope: str = "default",
        required_root_org_unit_id: str | None = None,
        requested_tenant_id: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]: ...


class PlatformOpsStorePort(Protocol):
    """Industry-agnostic Layer-1 operational store port (zero vertical tables)."""

    async def ping(self) -> bool: ...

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

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext: ...


class TemporalWorkflowQueryPort(Protocol):
    """Generic Layer-1 Temporal workflow query port returning JSON-serializable snapshots."""

    async def query_workflow(
        self,
        *,
        workflow_id: str,
        query_name: str,
    ) -> Result[JsonValue | None, DomainError]: ...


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


class IngressTemporalDispatcherPort(Protocol):
    """Domain-agnostic Temporal dispatcher for unified COMMAND ingress routes."""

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
class PipelineStageStatusDto:
    """Live per-stage operational metrics merged onto PipelineGraphSpec nodes."""

    stage_id: str
    processed_24h: int = 0
    failed_24h: int = 0
    lag_count: int = 0


@dataclass(frozen=True)
class PipelineWithLiveMetricsDto:
    """Declarative PipelineGraphSpec combined with live stage counters."""

    spec: PipelineGraphSpec
    stage_metrics: tuple[PipelineStageStatusDto, ...] = ()


class PipelineCatalogPort(Protocol):
    """Read-only port returning PipelineGraphSpec definitions and live counts."""

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]: ...
