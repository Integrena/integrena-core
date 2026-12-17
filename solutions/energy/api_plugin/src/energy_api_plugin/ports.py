"""Energy vertical API ports and boundary DTOs (zero apps/* imports)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from energy_api_plugin.snapshots import (
    DataExplorerEntityKey,
    LineageDbSnapshot,
    RecordDetailSnapshot,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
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
from http_api import OpsPage
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class LiveExtractionProgressDto:
    """Real-time Temporal @workflow.query snapshot of an active multi-HES extraction."""

    correlation_id: str
    total_slices: int
    dispatched_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int


class EnergyTemporalOpsPort(Protocol):
    """Energy outbound port querying extraction progress and triggering slice/quarantine replays."""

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


class EnergyOpsStorePort(Protocol):
    """Energy vertical PostgreSQL operational read-model port backing Energy Cockpit routers."""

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


__all__ = [
    "DataExplorerEntityKey",
    "EnergyOpsStorePort",
    "EnergyTemporalOpsPort",
    "LineageDbSnapshot",
    "LiveExtractionProgressDto",
    "QuarantinePageResultDto",
    "QuarantineQueryPort",
    "QuarantineRowDto",
    "RecordDetailSnapshot",
]
