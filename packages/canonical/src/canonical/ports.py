"""Pure domain repository Protocols for Integrena operational entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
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
from canonical.models.extraction import ExtractionJob, ExtractionSlice
from canonical.models.meter_asset import MeterAsset
from canonical.models.outage import OutageRecord
from canonical.models.transactional import (
    DeliveryLedgerEntry,
    GlobalEntityMapEntry,
    RawEventAudit,
    ServiceOrder,
    WorkOrder,
)
from canonical.result import DomainError, Result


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
    """Port for SCD Type-2 Meter-to-HES Asset Directory persistence."""

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None: ...

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]: ...

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None: ...

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]: ...

    async def list_current_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterAsset]: ...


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
    """Port for high-throughput storm outage upserts and two-phase lease escalation sweeps."""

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
    """Repository port for durable MasterDataSyncWorkflow execution history."""

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]: ...

    async def get_run_by_id(self, run_id: str) -> SyncRun | None: ...

    async def list_runs_by_connection(
        self,
        connection_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]: ...

    async def count_runs_by_connection(self, connection_id: str) -> int: ...
