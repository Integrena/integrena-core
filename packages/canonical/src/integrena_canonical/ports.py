"""Pure domain repository Protocols for Integrena operational entities."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from integrena_canonical.enums import DeliveryClaimOutcome, DeliverySourceRefType, GemEntityType
from integrena_canonical.models.batch_manifest import BatchManifest
from integrena_canonical.models.meter_asset import MeterAsset
from integrena_canonical.models.transactional import (
    DeliveryLedgerEntry,
    GlobalEntityMapEntry,
    RawEventAudit,
    ServiceOrder,
    WorkOrder,
)
from integrena_canonical.result import DomainError, Result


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
