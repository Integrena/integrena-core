"""Request-scoped PostgreSQL OpsStorePort adapter backed by DatabaseProvider (zero background loops)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from datetime import datetime

import structlog
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from api.ports import LineageDbSnapshot, OpsPage, OpsStorePort
from canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryLedgerEntry,
    DeliveryStatus,
    DomainError,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    OperatorAuditEntry,
    OpsHealthMetricsSnapshot,
    OutageRecord,
    OutageStatus,
    Result,
)
from database import (
    DatabaseError,
    DatabaseProvider,
    SqlAlchemyAuditLogRepository,
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyOpsReadRepository,
    intercept_db_errors,
)
from strace import SqlAlchemyTraceRepository, TraceLineageItemDTO

logger = structlog.get_logger(__name__)


class SqlAlchemyOpsStore(OpsStorePort):
    """Production PostgreSQL operational store using REPEATABLE READ READ ONLY snapshot reads."""

    def __init__(self, *, db_provider: DatabaseProvider) -> None:
        self._db_provider = db_provider

    @contextlib.asynccontextmanager
    async def _read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        async with self._db_provider.session() as session, session.begin():
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            yield session

    async def ping(self) -> bool:
        try:
            async with self._db_provider.session() as session:
                await session.execute(text("SELECT 1"))
            return True
        except (SQLAlchemyError, OSError, TimeoutError):
            logger.exception("ops_store_ping_failed")
            return False

    async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot:
        async with self._read_only_snapshot_session() as session:
            return await SqlAlchemyOpsReadRepository(session).get_24h_health_metrics(
                since_utc=since_utc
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
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyOpsReadRepository(session).get_delivery_by_id(delivery_id)

    async def list_outages(
        self,
        *,
        status: OutageStatus | str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OutageRecord]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_outages(
                status=status,
                feeder_id=feeder_id,
                transformer_id=transformer_id,
                meter_serial=meter_serial,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_outages(
                status=status,
                feeder_id=feeder_id,
                transformer_id=transformer_id,
                meter_serial=meter_serial,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot:
        """Execute all <2s lineage lookups & correlation cross-links inside ONE DB session."""
        clean = query.strip()
        if not clean:
            return LineageDbSnapshot()
        async with self._read_only_snapshot_session() as session:
            ops_repo = SqlAlchemyOpsReadRepository(session)
            meter_repo = SqlAlchemyMeterAssetRepository(session)
            batch_repo = SqlAlchemyBatchManifestRepository(session)
            job_repo = SqlAlchemyExtractionJobRepository(session)
            trace_repo = SqlAlchemyTraceRepository(session)

            meter_asset = await meter_repo.get_current_by_serial(clean)
            if meter_asset is None:
                by_sp = await ops_repo.find_meter_assets_by_service_point(clean, limit=1)
                meter_asset = by_sp[0] if by_sp else None

            batches_map: dict[str, BatchManifest] = {}
            direct_batch = await batch_repo.get_by_id(clean)
            if direct_batch is not None:
                batches_map[direct_batch.id] = direct_batch
            for b in await ops_repo.list_batches(correlation_id=clean, limit=25):
                batches_map[b.id] = b

            extraction_job = await job_repo.get_job_by_id(clean)
            if extraction_job is None:
                extraction_job = await job_repo.get_job_by_correlation_id(clean)

            deliveries_map: dict[str, DeliveryLedgerEntry] = {
                d.id: d for d in await ops_repo.find_deliveries_matching_query(clean, limit=25)
            }
            outages_map: dict[str, OutageRecord] = {
                o.id: o for o in await ops_repo.find_outages_matching(clean, limit=25)
            }
            service_orders = await ops_repo.find_service_orders_matching(clean, limit=5)
            work_orders = await ops_repo.find_work_orders_matching(clean, limit=5)
            service_order = service_orders[0] if service_orders else None
            work_order = work_orders[0] if work_orders else None

            # Cross-link discovered correlation_id & meter_serial inside the same snapshot session.
            discovered_corr: str | None = None
            if direct_batch is not None and direct_batch.correlation_id:
                discovered_corr = direct_batch.correlation_id
            elif extraction_job is not None:
                discovered_corr = extraction_job.correlation_id
            elif service_order is not None and service_order.correlation_id:
                discovered_corr = service_order.correlation_id
            elif work_order is not None and work_order.correlation_id:
                discovered_corr = work_order.correlation_id
            elif deliveries_map:
                first_dlv = next(iter(deliveries_map.values()))
                discovered_corr = first_dlv.correlation_id

            if discovered_corr and discovered_corr != clean:
                if extraction_job is None:
                    extraction_job = await job_repo.get_job_by_correlation_id(discovered_corr)
                for b in await ops_repo.list_batches(correlation_id=discovered_corr, limit=25):
                    batches_map[b.id] = b
                for d in await ops_repo.find_deliveries_matching_query(discovered_corr, limit=25):
                    deliveries_map[d.id] = d

            if meter_asset is not None and meter_asset.meter_serial != clean:
                for o in await ops_repo.find_outages_matching(meter_asset.meter_serial, limit=25):
                    outages_map[o.id] = o
                if service_order is None:
                    so_by_meter = await ops_repo.find_service_orders_matching(
                        meter_asset.meter_serial, limit=1
                    )
                    service_order = so_by_meter[0] if so_by_meter else None
                if work_order is None:
                    wo_by_meter = await ops_repo.find_work_orders_matching(
                        meter_asset.meter_serial, limit=1
                    )
                    work_order = wo_by_meter[0] if wo_by_meter else None

            trace_lookup_key = discovered_corr or clean
            traces: tuple[TraceLineageItemDTO, ...] = tuple(
                await trace_repo.find_traces_by_correlation_id(trace_lookup_key, limit=50)
            )
            if not traces:
                traces = tuple(await trace_repo.get_trace_lineage(clean))

            return LineageDbSnapshot(
                meter_asset=meter_asset,
                batches=tuple(batches_map.values()),
                extraction_job=extraction_job,
                deliveries=tuple(deliveries_map.values()),
                outages=tuple(outages_map.values()),
                service_order=service_order,
                work_order=work_order,
                traces=traces,
            )

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        async with self._db_provider.session() as session:
            try:
                res = await SqlAlchemyAuditLogRepository(session).append(entry)
                if res.is_err:
                    await session.rollback()
                    return res
                async with intercept_db_errors():
                    await session.commit()
                return res
            except (DatabaseError, SQLAlchemyError) as exc:
                await session.rollback()
                logger.exception(
                    "audit_log_commit_failed",
                    audit_id=entry.id,
                    action=entry.action,
                    resource_id=entry.resource_id,
                )
                return Result.fail(
                    DomainError(
                        code="AUDIT_LOG_PERSIST_FAILED",
                        message=f"Failed to persist immutable operator audit record: {exc}",
                        remediation_hint="Verify PostgreSQL connectivity and audit_log constraints.",
                        retryable=True,
                    )
                )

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
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyAuditLogRepository(session)
            items = await repo.list_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)
