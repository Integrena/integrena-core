"""Energy operational cockpit queries: 24h health, batches, extractions, and meter events."""

from __future__ import annotations

from datetime import datetime

from delivery_ledger import (
    DeliveryStatus,
    SqlAlchemyDeliveryLedgerRepository,
)
from energy.api.adapters.sqlalchemy_energy_ops_store._base import _SqlAlchemyEnergyOpsBase
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    OpsHealthMetricsSnapshot,
)
from energy.entities.repositories import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyOpsReadRepository,
)
from http_api import OpsPage


class _EnergyOperationalQueriesMixin(_SqlAlchemyEnergyOpsBase):
    """Energy telemetry, AMI batch, extraction job, and meter event operational queries."""

    async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot:
        async with self._read_only_snapshot_session() as session:
            energy = await SqlAlchemyOpsReadRepository(session).get_24h_energy_health_metrics(
                since_utc=since_utc
            )
            failed_deliveries = await SqlAlchemyDeliveryLedgerRepository(session).count_deliveries(
                status=DeliveryStatus.FAILED,
                from_utc=since_utc,
            )
            return OpsHealthMetricsSnapshot(
                raw_rows_24h=energy.raw_rows_24h,
                valid_rows_24h=energy.valid_rows_24h,
                quarantined_rows_24h=energy.quarantined_rows_24h,
                duplicate_rows_24h=energy.duplicate_rows_24h,
                active_extraction_jobs=energy.active_extraction_jobs,
                open_meter_events=energy.open_meter_events,
                escalated_meter_events=energy.escalated_meter_events,
                failed_deliveries_24h=failed_deliveries,
                open_outage_events=energy.open_outage_events,
                escalated_outage_events_24h=energy.escalated_outage_events_24h,
                outage_events_24h=energy.outage_events_24h,
            )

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
    ) -> OpsPage[BatchManifest]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_batches(
                status=status,
                hes_vendor=hes_vendor,
                correlation_id=correlation_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_batches(
                status=status,
                hes_vendor=hes_vendor,
                correlation_id=correlation_id,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def get_batch_by_id(self, batch_id: str) -> BatchManifest | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyBatchManifestRepository(session).get_by_id(batch_id)

    async def sum_silver_interval_rows(self) -> int:
        async with self._read_only_snapshot_session() as session:
            return await SqlAlchemyOpsReadRepository(session).sum_silver_interval_rows()

    async def get_entity_catalog_counts(self) -> dict[str, int]:
        async with self._read_only_snapshot_session() as session:
            return await SqlAlchemyOpsReadRepository(session).get_entity_catalog_counts()

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_silver_batches(
                hes_vendor=hes_vendor,
                batch_id=batch_id,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_silver_batches(
                hes_vendor=hes_vendor,
                batch_id=batch_id,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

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
    ) -> OpsPage[ExtractionJob]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_extraction_jobs(
                status=status,
                requested_by_system=requested_by_system,
                hes_vendor=hes_vendor,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_extraction_jobs(
                status=status,
                requested_by_system=requested_by_system,
                hes_vendor=hes_vendor,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def get_extraction_job_by_id(self, job_id: str) -> ExtractionJob | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyExtractionJobRepository(session).get_job_by_id(job_id)

    async def get_extraction_job_with_slices(
        self, job_id: str
    ) -> tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyExtractionJobRepository(session)
            job = await repo.get_job_by_id(job_id)
            if job is None:
                return None
            slices = tuple(await repo.list_slices_by_job_id(job.id))
            return (job, slices)

    async def get_extraction_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyOpsReadRepository(session).get_extraction_slice_by_id(slice_id)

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
    ) -> OpsPage[MeterEvent]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_meter_events(
                query=query,
                event_category=event_category,
                severity=severity,
                status=status,
                hes_vendor=hes_vendor,
                feeder_id=feeder_id,
                transformer_id=transformer_id,
                meter_serial=meter_serial,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_meter_events(
                query=query,
                event_category=event_category,
                severity=severity,
                status=status,
                hes_vendor=hes_vendor,
                feeder_id=feeder_id,
                transformer_id=transformer_id,
                meter_serial=meter_serial,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)
