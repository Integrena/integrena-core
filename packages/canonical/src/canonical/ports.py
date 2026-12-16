"""Pure domain repository Protocols for Integrena operational entities."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Protocol

from canonical.enums import (
    DeliveryClaimOutcome,
    DeliverySourceRefType,
    ExtractionSliceStatus,
    GemEntityType,
)
from canonical.models.audit import OperatorAuditEntry
from canonical.models.batch_manifest import BatchManifest
from canonical.models.connections import ConnectionEntityConfig, ConnectionSpec, SyncRun
from canonical.models.consumer import Consumer
from canonical.models.disconnect import (
    DeviceCommand,
    DeviceCommandBatch,
    DisconnectPolicy,
    UtilityCalendarEvent,
)
from canonical.models.extraction import ExtractionJob, ExtractionSlice
from canonical.models.grid_topology import GridTopology
from canonical.models.meter_asset import (
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterTopologySnapshot,
)
from canonical.models.meter_hes_binding import MeterHesBinding
from canonical.models.outage import OutageRecord
from canonical.models.premise import Premise
from canonical.models.service_point import ServicePoint
from canonical.models.transactional import (
    DeliveryLedgerEntry,
    GlobalEntityMapEntry,
    RawEventAudit,
    ServiceOrder,
    WorkOrder,
)
from canonical.models.webhook import WebhookEndpoint, WebhookEventRoute
from seedwork import ConflictError, DomainError, Result


@dataclass(frozen=True, kw_only=True)
class IdempotencyPayloadMismatchError(ConflictError):
    """Returned when an idempotency key is reused with a different payload SHA-256."""

    code: str = "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH"
    idempotency_key: str = ""


@dataclass(frozen=True)
class DeliveryClaimResult:
    """Explicit outcome of a Phase 1 atomic Two-Phase Delivery Ledger claim."""

    entry: DeliveryLedgerEntry
    outcome: DeliveryClaimOutcome

    @property
    def is_claimed_for_execution(self) -> bool:
        return self.outcome in (
            DeliveryClaimOutcome.CLAIMED_NEW,
            DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
        )


class MeterAssetRepositoryPort(Protocol):
    """Port for pure SCD Type-2 MeterAsset persistence and AMI/Outage read projections."""

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None: ...

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]: ...

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None: ...

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]: ...

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]: ...

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]: ...


class ConsumerRepositoryPort(Protocol):
    """Port for authoritative Consumer (Customer / Billing Account) persistence."""

    async def get_by_id(self, consumer_id: str) -> Consumer | None: ...

    async def get_by_account_number(self, account_number: str) -> Consumer | None: ...

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]: ...


class PremiseRepositoryPort(Protocol):
    """Port for authoritative Premise persistence keyed by business ``premise_code``."""

    async def get_by_id(self, premise_id: str) -> Premise | None: ...

    async def get_by_code(self, premise_code: str) -> Premise | None: ...

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]: ...


class ServicePointRepositoryPort(Protocol):
    """Port for authoritative ServicePoint persistence keyed by business ``service_point_code``."""

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None: ...

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None: ...

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]: ...


class MeterHesBindingRepositoryPort(Protocol):
    """Port for operational Meter-to-HES routing bindings (AMI extraction, replay, commands)."""

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None: ...

    async def get_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterHesBinding]: ...

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]: ...

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]: ...


class GridTopologyRepositoryPort(Protocol):
    """Port for GIS electrical network topology (Substation -> Feeder -> Transformer)."""

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None: ...

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]: ...


class BatchManifestRepositoryPort(Protocol):
    """Port for zero-loss AMI BatchManifest persistence."""

    async def get_by_id(self, batch_id: str) -> BatchManifest | None: ...

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None: ...

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]: ...


class RawEventAuditRepositoryPort(Protocol):
    """Port for inbound transactional raw request/response audit persistence."""

    async def get_by_id(self, event_id: str) -> RawEventAudit | None: ...

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None: ...

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None: ...

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None: ...

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]: ...


class GlobalEntityMapRepositoryPort(Protocol):
    """Port for the Global Entity Map (GEM) cross-system identifier registry."""

    async def resolve_canonical_id(
        self,
        *,
        entity_type: GemEntityType,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None: ...

    async def resolve_external_id(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None: ...

    async def list_for_canonical(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]: ...

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]: ...

    async def reassign_external_id(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]: ...


class ServiceOrderRepositoryPort(Protocol):
    """Port for authoritative canonical ServiceOrder persistence."""

    async def get_by_id(self, order_id: str) -> ServiceOrder | None: ...

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None: ...

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]: ...


class WorkOrderRepositoryPort(Protocol):
    """Port for authoritative canonical WorkOrder persistence."""

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None: ...

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None: ...

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]: ...


class DeliveryLedgerRepositoryPort(Protocol):
    """Port for Two-Phase idempotent Outbound Delivery Ledger persistence."""

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None: ...

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None: ...

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: DeliverySourceRefType,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]: ...

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]: ...

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]: ...


class OutageRepositoryPort(Protocol):
    """Port for high-throughput outage upserts and two-phase lease escalation sweeps."""

    async def get_by_external_id(self, external_outage_id: str) -> OutageRecord | None: ...

    async def bulk_upsert(
        self, records: Sequence[OutageRecord]
    ) -> Result[tuple[OutageRecord, ...], DomainError]: ...

    async def claim_overdue_open_outages(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        limit: int = 500,
    ) -> Result[tuple[OutageRecord, ...], DomainError]: ...

    async def confirm_escalated(
        self,
        *,
        outage_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]: ...

    async def release_escalation_claim(
        self,
        *,
        outage_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]: ...

    async def mark_restored(
        self,
        *,
        external_outage_id: str,
        restored_at_utc: datetime,
    ) -> Result[OutageRecord, DomainError]: ...


class ExtractionJobRepositoryPort(Protocol):
    """Port for multi-HES MDM scatter-gather ExtractionJob and ExtractionSlice tracking."""

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]: ...

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None: ...

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None: ...

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]: ...

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None: ...

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]: ...

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]: ...

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]: ...


class AuditLogRepositoryPort(Protocol):
    """Append-only immutable operator audit trail repository port."""

    async def append(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]: ...

    async def list_recent(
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
    ) -> tuple[OperatorAuditEntry, ...]: ...

    async def count_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int: ...


class ConnectionRepositoryPort(Protocol):
    """Repository port for self-service utility ConnectionSpec and ConnectionEntityConfig records."""

    async def list_connections(self) -> tuple[ConnectionSpec, ...]: ...

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None: ...

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None: ...

    async def save_connection(
        self, spec: ConnectionSpec
    ) -> Result[ConnectionSpec, DomainError]: ...

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]: ...

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]: ...

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]: ...

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None: ...

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]: ...

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]: ...

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]: ...


class SyncRunRepositoryPort(Protocol):
    """Repository port for durable ConnectionEntitySyncWorkflow execution history."""

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]: ...

    async def get_run_by_id(self, run_id: str) -> SyncRun | None: ...

    async def list_runs_by_connection(
        self,
        connection_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]: ...

    async def list_runs_by_entity(
        self,
        connection_entity_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]: ...

    async def list_active_runs_by_entity(
        self,
        connection_entity_id: str,
    ) -> tuple[SyncRun, ...]: ...

    async def count_runs_by_connection(self, connection_id: str) -> int: ...


@dataclass(frozen=True)
class OAuth2TokenRecord:
    """Cached OAuth2 token pair for a connection (secrets excluded from repr)."""

    connection_id: str
    access_token: str = field(repr=False)
    expires_at_utc: datetime
    updated_at_utc: datetime
    refresh_token: str | None = field(default=None, repr=False)
    token_type: str = "Bearer"

    def __post_init__(self) -> None:
        if not self.connection_id.strip():
            raise ValueError("connection_id must be non-empty")
        if not self.access_token.strip():
            raise ValueError("access_token must be non-empty")
        if not self.token_type.strip():
            raise ValueError("token_type must be non-empty")
        if self.expires_at_utc.tzinfo is None or self.expires_at_utc.utcoffset() is None:
            raise ValueError("expires_at_utc must be timezone-aware UTC")
        if self.updated_at_utc.tzinfo is None or self.updated_at_utc.utcoffset() is None:
            raise ValueError("updated_at_utc must be timezone-aware UTC")
        object.__setattr__(self, "expires_at_utc", self.expires_at_utc.astimezone(UTC))
        object.__setattr__(self, "updated_at_utc", self.updated_at_utc.astimezone(UTC))


class OAuth2TokenStorePort(Protocol):
    """Cross-worker OAuth2 token store with PostgreSQL ``SELECT ... FOR UPDATE`` locking."""

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None: ...

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]: ...

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]: ...


class WebhookEndpointRepositoryPort(Protocol):
    """Repository port for Unified Inbound Webhook Endpoints and multiplexed Event Routes."""

    async def list_endpoints(
        self,
        *,
        bound_connection_id: str | None = None,
    ) -> tuple[WebhookEndpoint, ...]: ...

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None: ...

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None: ...

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]: ...

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]: ...

    async def save_route(
        self, route: WebhookEventRoute
    ) -> Result[WebhookEventRoute, DomainError]: ...

    async def delete_route(
        self, *, endpoint_id: str, route_id: str
    ) -> Result[bool, DomainError]: ...


class DisconnectPolicyRepositoryPort(Protocol):
    """Repository port for DB-configurable Disconnect Policies and Utility Calendar Events."""

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None: ...

    async def save_policy(
        self, policy: DisconnectPolicy
    ) -> Result[DisconnectPolicy, DomainError]: ...

    async def list_calendar_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
    ) -> tuple[UtilityCalendarEvent, ...]: ...

    async def save_calendar_event(
        self, event: UtilityCalendarEvent
    ) -> Result[UtilityCalendarEvent, DomainError]: ...

    async def delete_calendar_event(self, event_id: str) -> Result[bool, DomainError]: ...


class DeviceCommandRepositoryPort(Protocol):
    """Repository port for durable multi-meter DeviceCommandBatch & DeviceCommand execution."""

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None: ...

    async def get_batches_by_ids(
        self, batch_ids: Sequence[str]
    ) -> tuple[DeviceCommandBatch, ...]: ...

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None: ...

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None: ...

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]: ...

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]: ...

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None: ...

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None: ...

    async def list_commands_by_batch(
        self,
        batch_id: str,
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]: ...
