"""Request-scoped PostgreSQL OpsStorePort adapter backed by DatabaseProvider (zero background loops)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from datetime import datetime

import structlog
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from api.ports import (
    DataExplorerEntityKey,
    LineageDbSnapshot,
    OpsPage,
    OpsStorePort,
    RecordDetailSnapshot,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    derive_delivery_workflow_id,
)
from audit import (
    DatabaseProviderAuditLogRepository,
    OperatorAuditEntry,
    RawEventAudit,
    SqlAlchemyAuditLogRepository,
    SqlAlchemyRawEventAuditRepository,
)
from connections import SqlAlchemySyncRunRepository
from database import DatabaseProvider
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    SqlAlchemyDeliveryLedgerRepository,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    Consumer,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    GemEntityType,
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
from energy_store import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyOpsReadRepository,
)
from entity_map import GlobalEntityMapEntry, SqlAlchemyGlobalEntityMapRepository
from seedwork import DomainError, JsonDict, Result
from strace import SqlAlchemyTraceRepository, TraceLineageItemDTO

logger = structlog.get_logger(__name__)

_MAX_WORKFLOW_BATCH_RECORDS = 200


def _meter_event_cluster_patterns(*, event_id: str, external_event_id: str) -> tuple[JsonDict, ...]:
    """Build JSONB containment patterns for METER_EVENT_CLUSTER delivery lookup."""
    patterns: list[JsonDict] = []
    if event_id.strip():
        patterns.append({"outages": [{"outageId": event_id.strip()}]})
    if external_event_id.strip():
        patterns.append({"outages": [{"externalOutageId": external_event_id.strip()}]})
    return tuple(patterns)


def _delivery_contains_meter_event(
    delivery: DeliveryLedgerEntry,
    *,
    event_id: str,
    external_event_id: str,
) -> bool:
    """Return True if a delivery ledger entry explicitly delivered this meter event (fail-closed)."""
    if delivery.source_ref_type == DeliverySourceRefType.METER_EVENT:
        return delivery.source_ref_id in (event_id, external_event_id)
    if delivery.source_ref_type != DeliverySourceRefType.METER_EVENT_CLUSTER:
        return False
    payload = delivery.request_payload_json
    if not isinstance(payload, dict):
        return False
    outages_list = payload.get("outages")
    if not isinstance(outages_list, list):
        return False
    for item in outages_list:
        if not isinstance(item, dict):
            continue
        if item.get("outageId") == event_id or item.get("externalOutageId") == external_event_id:
            return True
    return False


def _delivery_contains_device_command(
    delivery: DeliveryLedgerEntry,
    *,
    command_id: str,
    external_command_id: str,
    hes_delivery_ledger_id: str | None,
    mdm_callback_delivery_id: str | None,
) -> bool:
    """Return True only if a delivery ledger entry explicitly targeted this meter command (fail-closed)."""
    if delivery.id in (hes_delivery_ledger_id, mdm_callback_delivery_id):
        return True
    payload = delivery.request_payload_json
    if not isinstance(payload, dict):
        return False
    if (
        payload.get("command_id") == command_id
        or payload.get("external_command_id") == external_command_id
    ):
        return True
    cmds_list = payload.get("commands")
    if isinstance(cmds_list, list):
        for item in cmds_list:
            if not isinstance(item, dict):
                continue
            if (
                item.get("command_id") == command_id
                or item.get("external_command_id") == external_command_id
            ):
                return True
    return False


def _extract_workflow_correlation_id(workflow_id: str) -> str:
    """Derive the domain batch/run correlation ID from a Temporal workflow ID."""
    clean = workflow_id.strip()
    if clean.startswith("stream-"):
        parts = clean.split("-", 2)
        if len(parts) == 3 and parts[2].strip():
            return parts[2].strip()
    if clean.startswith("sync:"):
        parts = clean.split(":")
        if len(parts) >= 4 and parts[3].strip():
            return parts[3].strip()
    return clean


def _extract_workflow_batch_records(
    *,
    deliveries: tuple[DeliveryLedgerEntry, ...],
    raw_event: RawEventAudit | None,
    workflow_type: str,
) -> tuple[WorkflowPipelineBatchRecord, ...]:
    """Extract normalized batch records linked to one workflow run for drill-down inspection."""
    records: list[WorkflowPipelineBatchRecord] = []
    seen_ids: set[str] = set()

    for dlv in deliveries:
        payload = dlv.request_payload_json
        if not isinstance(payload, dict):
            continue
        raw_outages = payload.get("outages")
        if not isinstance(raw_outages, list):
            continue
        for item in raw_outages:
            if not isinstance(item, dict):
                continue
            out_id = str(item.get("outageId") or "").strip()
            ext_id = str(item.get("externalOutageId") or "").strip()
            rec_id = out_id or ext_id
            if not rec_id or rec_id in seen_ids:
                continue
            seen_ids.add(rec_id)
            meter = str(item.get("meterSerial") or "").strip() or None
            feeder = str(item.get("feederId") or "").strip()
            xfmr = str(item.get("transformerId") or "").strip()
            sev = str(item.get("severity") or "").strip()
            summary_parts = [p for p in (sev, feeder, xfmr) if p]
            records.append(
                WorkflowPipelineBatchRecord(
                    entity_key=DataExplorerEntityKey.METER_EVENTS.value,
                    record_id=rec_id,
                    display_key=ext_id or rec_id,
                    meter_serial=meter,
                    summary=" · ".join(summary_parts) if summary_parts else None,
                    status=str(item.get("status") or "").strip() or None,
                    delivery_status=dlv.status.value,
                )
            )
            if len(records) >= _MAX_WORKFLOW_BATCH_RECORDS:
                return tuple(records)

    if not records and raw_event is not None and isinstance(raw_event.request_payload_json, dict):
        raw_events = raw_event.request_payload_json.get("events")
        if isinstance(raw_events, list) and "Outage" in workflow_type:
            for item in raw_events:
                if not isinstance(item, dict):
                    continue
                ext_id = str(item.get("externalEventId") or "").strip()
                if not ext_id or ext_id in seen_ids:
                    continue
                seen_ids.add(ext_id)
                meter = str(item.get("meterSerial") or "").strip() or None
                feeder = str(item.get("feederId") or "").strip()
                sev = str(item.get("severity") or "").strip()
                summary_parts = [p for p in (sev, feeder) if p]
                records.append(
                    WorkflowPipelineBatchRecord(
                        entity_key=DataExplorerEntityKey.METER_EVENTS.value,
                        record_id=ext_id,
                        display_key=ext_id,
                        meter_serial=meter,
                        summary=" · ".join(summary_parts) if summary_parts else None,
                        status="OPEN",
                        delivery_status=None,
                    )
                )
                if len(records) >= _MAX_WORKFLOW_BATCH_RECORDS:
                    break

    return tuple(records)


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
            repo = SqlAlchemyDeliveryLedgerRepository(session)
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
            return await SqlAlchemyDeliveryLedgerRepository(session).get_by_id(delivery_id)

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

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot:
        """Execute all <2s lineage lookups & correlation cross-links inside ONE DB session."""
        clean = query.strip()
        if not clean:
            return LineageDbSnapshot()
        async with self._read_only_snapshot_session() as session:
            ops_repo = SqlAlchemyOpsReadRepository(session)
            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            meter_repo = SqlAlchemyMeterAssetRepository(session)
            job_repo = SqlAlchemyExtractionJobRepository(session)
            trace_repo = SqlAlchemyTraceRepository(session)

            meter_asset = await meter_repo.get_current_by_serial(clean)
            if meter_asset is None:
                by_sp = await ops_repo.find_meter_assets_by_service_point(clean, limit=1)
                meter_asset = by_sp[0] if by_sp else None

            hes_binding = await ops_repo.get_meter_hes_binding_by_id_or_serial(
                meter_asset.meter_serial if meter_asset is not None else clean
            )
            if meter_asset is None and hes_binding is not None:
                meter_asset = await meter_repo.get_current_by_serial(hes_binding.meter_serial)

            sp_lookup = (
                meter_asset.service_point_code
                if meter_asset is not None and meter_asset.service_point_code
                else clean
            )
            service_point = await ops_repo.get_service_point_by_id_or_code(sp_lookup)
            grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(sp_lookup)

            batch_repo = SqlAlchemyBatchManifestRepository(session)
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
                d.id: d for d in await delivery_repo.find_matching_queries((clean,), limit=25)
            }
            meter_events_map: dict[str, MeterEvent] = {
                ev.id: ev for ev in await ops_repo.find_meter_events_matching(clean, limit=25)
            }
            if meter_asset is None and meter_events_map:
                direct_event = next(
                    (
                        ev
                        for ev in meter_events_map.values()
                        if clean in (ev.id, ev.external_event_id)
                    ),
                    None,
                )
                distinct_serials = {ev.meter_serial for ev in meter_events_map.values()}
                primary_event = (
                    direct_event
                    if direct_event is not None
                    else (
                        next(iter(meter_events_map.values()))
                        if len(distinct_serials) == 1
                        else None
                    )
                )
                if primary_event is not None:
                    meter_asset = await meter_repo.get_current_by_serial(primary_event.meter_serial)
                    if hes_binding is None:
                        hes_binding = await ops_repo.get_meter_hes_binding_by_id_or_serial(
                            primary_event.meter_serial
                        )
                    event_sp_code = (
                        meter_asset.service_point_code
                        if meter_asset is not None and meter_asset.service_point_code
                        else primary_event.service_point_id
                    )
                    if event_sp_code:
                        if service_point is None:
                            service_point = await ops_repo.get_service_point_by_id_or_code(
                                event_sp_code
                            )
                        if grid_topology is None:
                            grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(
                                event_sp_code
                            )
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
                discovered_corr = next(
                    (
                        d.correlation_id
                        for d in deliveries_map.values()
                        if d.correlation_id and d.correlation_id.strip()
                    ),
                    None,
                )

            if discovered_corr and discovered_corr != clean:
                if extraction_job is None:
                    extraction_job = await job_repo.get_job_by_correlation_id(discovered_corr)
                for b in await ops_repo.list_batches(correlation_id=discovered_corr, limit=25):
                    batches_map[b.id] = b
                for d in await delivery_repo.find_matching_queries((discovered_corr,), limit=25):
                    deliveries_map[d.id] = d

            if meter_asset is not None and meter_asset.meter_serial != clean:
                for ev in await ops_repo.find_meter_events_matching(
                    meter_asset.meter_serial, limit=25
                ):
                    meter_events_map[ev.id] = ev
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

            event_delivery_refs = sorted(
                {
                    ref
                    for ev in meter_events_map.values()
                    for ref in (
                        ev.id,
                        ev.external_event_id,
                        ev.feeder_id,
                        ev.transformer_id,
                        ev.escalation_group_workflow_id,
                    )
                    if ref and ref.strip() and ref != clean
                }
            )
            if event_delivery_refs:
                event_candidates = await delivery_repo.find_matching_queries(
                    event_delivery_refs[:50], limit=100
                )
                for d in event_candidates:
                    if any(
                        _delivery_contains_meter_event(
                            d, event_id=ev.id, external_event_id=ev.external_event_id
                        )
                        for ev in meter_events_map.values()
                    ):
                        deliveries_map[d.id] = d
            for ev in list(meter_events_map.values())[:10]:
                already_linked = any(
                    _delivery_contains_meter_event(
                        d, event_id=ev.id, external_event_id=ev.external_event_id
                    )
                    for d in deliveries_map.values()
                )
                if already_linked:
                    continue
                cluster_matches = await delivery_repo.find_by_source_ref_type_and_payload_contains(
                    source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER.value,
                    payload_patterns=_meter_event_cluster_patterns(
                        event_id=ev.id,
                        external_event_id=ev.external_event_id,
                    ),
                    limit=10,
                )
                for d in cluster_matches:
                    deliveries_map[d.id] = d
            if discovered_corr is None and deliveries_map:
                discovered_corr = next(
                    (
                        d.correlation_id
                        for d in deliveries_map.values()
                        if d.correlation_id and d.correlation_id.strip()
                    ),
                    None,
                )

            trace_lookup_key = discovered_corr or clean
            traces: tuple[TraceLineageItemDTO, ...] = tuple(
                await trace_repo.find_traces_by_correlation_id(trace_lookup_key, limit=50)
            )
            if not traces:
                traces = tuple(await trace_repo.get_trace_lineage(clean))

            return LineageDbSnapshot(
                meter_asset=meter_asset,
                service_point=service_point,
                hes_binding=hes_binding,
                grid_topology=grid_topology,
                batches=tuple(batches_map.values()),
                extraction_job=extraction_job,
                deliveries=tuple(deliveries_map.values()),
                meter_events=tuple(meter_events_map.values()),
                service_order=service_order,
                work_order=work_order,
                traces=traces,
            )

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        res = await DatabaseProviderAuditLogRepository(self._db_provider).append(entry)
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "audit_log_append_failed",
                audit_id=entry.id,
                action=entry.action,
                resource_id=entry.resource_id,
                error_code=err.code,
                error_category=err.category.value,
            )
        return res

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

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterAsset]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_meter_assets(
                query=query,
                hes_vendor=hes_vendor,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_meter_assets(
                query=query,
                hes_vendor=hes_vendor,
                status=status,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServiceOrder]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_service_orders(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_service_orders(
                query=query, status=status, source_connection_id=source_connection_id
            )
            return OpsPage(items=items, total_count=total)

    async def list_work_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[WorkOrder]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_work_orders(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_work_orders(
                query=query, status=status, source_connection_id=source_connection_id
            )
            return OpsPage(items=items, total_count=total)

    async def list_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Consumer]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_consumers(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_consumers(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_premises(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Premise]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_premises(
                query=query,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_premises(
                query=query,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_service_points(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServicePoint]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_service_points(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_service_points(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterHesBinding]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_meter_hes_bindings(
                query=query,
                hes_vendor=hes_vendor,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_meter_hes_bindings(
                query=query,
                hes_vendor=hes_vendor,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[GridTopology]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_grid_topology(
                query=query,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_grid_topology(
                query=query,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommand]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_device_commands(
                query=query,
                status=status,
                hes_vendor=hes_vendor,
                batch_id=batch_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_device_commands(
                query=query,
                status=status,
                hes_vendor=hes_vendor,
                batch_id=batch_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_device_command_batches(
                status=status,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_device_command_batches(status=status)
            return OpsPage(items=items, total_count=total)

    async def get_orphan_quality_checks(self) -> tuple[OrphanCheckSummary, ...]:
        async with self._read_only_snapshot_session() as session:
            return await SqlAlchemyOpsReadRepository(session).get_orphan_quality_checks()

    async def get_record_detail_snapshot(
        self, *, entity_type: str, record_id: str
    ) -> RecordDetailSnapshot | None:
        alias_map: dict[str, DataExplorerEntityKey] = {
            "consumer": DataExplorerEntityKey.CONSUMERS,
            DataExplorerEntityKey.CONSUMERS.value: DataExplorerEntityKey.CONSUMERS,
            "premise": DataExplorerEntityKey.PREMISES,
            DataExplorerEntityKey.PREMISES.value: DataExplorerEntityKey.PREMISES,
            "service_point": DataExplorerEntityKey.SERVICE_POINTS,
            DataExplorerEntityKey.SERVICE_POINTS.value: DataExplorerEntityKey.SERVICE_POINTS,
            "meter_asset": DataExplorerEntityKey.METER_ASSETS,
            DataExplorerEntityKey.METER_ASSETS.value: DataExplorerEntityKey.METER_ASSETS,
            "meter_hes_binding": DataExplorerEntityKey.METER_HES_BINDINGS,
            DataExplorerEntityKey.METER_HES_BINDINGS.value: DataExplorerEntityKey.METER_HES_BINDINGS,
            DataExplorerEntityKey.GRID_TOPOLOGY.value: DataExplorerEntityKey.GRID_TOPOLOGY,
            "service_order": DataExplorerEntityKey.SERVICE_ORDERS,
            DataExplorerEntityKey.SERVICE_ORDERS.value: DataExplorerEntityKey.SERVICE_ORDERS,
            "work_order": DataExplorerEntityKey.WORK_ORDERS,
            DataExplorerEntityKey.WORK_ORDERS.value: DataExplorerEntityKey.WORK_ORDERS,
            "meter_event": DataExplorerEntityKey.METER_EVENTS,
            DataExplorerEntityKey.METER_EVENTS.value: DataExplorerEntityKey.METER_EVENTS,
            "device_command": DataExplorerEntityKey.DEVICE_COMMANDS,
            DataExplorerEntityKey.DEVICE_COMMANDS.value: DataExplorerEntityKey.DEVICE_COMMANDS,
        }
        clean_type = alias_map.get(entity_type.strip().lower())
        clean_id = record_id.strip()
        if clean_type is None or not clean_id:
            return None
        async with self._read_only_snapshot_session() as session:
            ops_repo = SqlAlchemyOpsReadRepository(session)
            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            gem_repo = SqlAlchemyGlobalEntityMapRepository(session)
            trace_repo = SqlAlchemyTraceRepository(session)

            consumer: Consumer | None = None
            premise: Premise | None = None
            service_point: ServicePoint | None = None
            meter: MeterAsset | None = None
            hes_binding: MeterHesBinding | None = None
            grid_topology: GridTopology | None = None
            service_order: ServiceOrder | None = None
            work_order: WorkOrder | None = None
            meter_event: MeterEvent | None = None
            device_command: DeviceCommand | None = None
            device_command_batch: DeviceCommandBatch | None = None
            raw_event: RawEventAudit | None = None
            gem_entries: tuple[GlobalEntityMapEntry, ...] = ()
            deliveries_map: dict[str, DeliveryLedgerEntry] = {}
            batches_map: dict[str, BatchManifest] = {}
            correlation_key: str | None = None
            resolved_workflow_id: str | None = None
            resolved_id = clean_id

            if clean_type is DataExplorerEntityKey.CONSUMERS:
                consumer = await ops_repo.get_consumer_by_id_or_account(clean_id)
                if consumer is None:
                    return None
                resolved_id = consumer.id
                if consumer.source_event_id:
                    raw_event = await raw_repo.get_by_id(consumer.source_event_id)
                correlation_key = consumer.account_number
            elif clean_type is DataExplorerEntityKey.PREMISES:
                premise = await ops_repo.get_premise_by_id_or_code(clean_id)
                if premise is None:
                    return None
                resolved_id = premise.id
                if premise.source_event_id:
                    raw_event = await raw_repo.get_by_id(premise.source_event_id)
                correlation_key = premise.premise_code
            elif clean_type is DataExplorerEntityKey.SERVICE_POINTS:
                service_point = await ops_repo.get_service_point_by_id_or_code(clean_id)
                if service_point is None:
                    return None
                resolved_id = service_point.id
                if service_point.premise_code:
                    premise = await ops_repo.get_premise_by_id_or_code(service_point.premise_code)
                if service_point.account_number:
                    consumer = await ops_repo.get_consumer_by_id_or_account(
                        service_point.account_number
                    )
                grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(
                    service_point.service_point_code
                )
                if service_point.source_event_id:
                    raw_event = await raw_repo.get_by_id(service_point.source_event_id)
                correlation_key = service_point.service_point_code
            elif clean_type is DataExplorerEntityKey.METER_ASSETS:
                meter = await ops_repo.get_meter_asset_by_id_or_serial(clean_id)
                if meter is None:
                    return None
                resolved_id = meter.id
                if meter.source_event_id:
                    raw_event = await raw_repo.get_by_id(meter.source_event_id)
                hes_binding = await ops_repo.get_meter_hes_binding_by_id_or_serial(
                    meter.meter_serial
                )
                if meter.service_point_code:
                    service_point = await ops_repo.get_service_point_by_id_or_code(
                        meter.service_point_code
                    )
                    grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(
                        meter.service_point_code
                    )
                gem_entries = tuple(
                    await gem_repo.list_for_canonical(
                        entity_type=GemEntityType.METER_ASSET,
                        canonical_id=meter.meter_serial,
                    )
                )
                for d in await delivery_repo.find_matching_queries(
                    (meter.id, meter.meter_serial), limit=25
                ):
                    deliveries_map[d.id] = d
                batch_ids = sorted(
                    {
                        d.source_ref_id
                        for d in deliveries_map.values()
                        if d.source_ref_type == DeliverySourceRefType.BATCH
                    }
                )
                if batch_ids:
                    for linked_batch in await ops_repo.list_batches_by_ids(batch_ids):
                        batches_map[linked_batch.id] = linked_batch
                for b in await ops_repo.list_batches(correlation_id=meter.meter_serial, limit=10):
                    batches_map[b.id] = b
                correlation_key = meter.meter_serial
            elif clean_type is DataExplorerEntityKey.METER_HES_BINDINGS:
                hes_binding = await ops_repo.get_meter_hes_binding_by_id_or_serial(clean_id)
                if hes_binding is None:
                    return None
                resolved_id = hes_binding.id
                if hes_binding.source_event_id:
                    raw_event = await raw_repo.get_by_id(hes_binding.source_event_id)
                meter = await ops_repo.get_meter_asset_by_id_or_serial(hes_binding.meter_serial)
                correlation_key = hes_binding.meter_serial
            elif clean_type is DataExplorerEntityKey.GRID_TOPOLOGY:
                grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(clean_id)
                if grid_topology is None:
                    return None
                resolved_id = grid_topology.id
                if grid_topology.source_event_id:
                    raw_event = await raw_repo.get_by_id(grid_topology.source_event_id)
                service_point = await ops_repo.get_service_point_by_id_or_code(
                    grid_topology.service_point_code
                )
                correlation_key = grid_topology.service_point_code
            elif clean_type is DataExplorerEntityKey.SERVICE_ORDERS:
                service_order = await ops_repo.get_service_order_by_id_or_external(clean_id)
                if service_order is None:
                    return None
                resolved_id = service_order.id
                if service_order.source_event_id:
                    raw_event = await raw_repo.get_by_id(service_order.source_event_id)
                gem_entries = tuple(
                    await gem_repo.list_for_canonical(
                        entity_type=GemEntityType.SERVICE_ORDER,
                        canonical_id=service_order.id,
                    )
                )
                for d in await delivery_repo.find_matching_queries(
                    (
                        service_order.id,
                        service_order.external_order_id,
                        service_order.correlation_id or "",
                    ),
                    limit=25,
                ):
                    deliveries_map[d.id] = d
                correlation_key = service_order.correlation_id or service_order.id
            elif clean_type is DataExplorerEntityKey.WORK_ORDERS:
                work_order = await ops_repo.get_work_order_by_id_or_external(clean_id)
                if work_order is None:
                    return None
                resolved_id = work_order.id
                if work_order.source_event_id:
                    raw_event = await raw_repo.get_by_id(work_order.source_event_id)
                gem_entries = tuple(
                    await gem_repo.list_for_canonical(
                        entity_type=GemEntityType.WORK_ORDER,
                        canonical_id=work_order.id,
                    )
                )
                for d in await delivery_repo.find_matching_queries(
                    (
                        work_order.id,
                        work_order.external_work_order_id,
                        work_order.correlation_id or "",
                    ),
                    limit=25,
                ):
                    deliveries_map[d.id] = d
                correlation_key = work_order.correlation_id or work_order.id
            elif clean_type is DataExplorerEntityKey.METER_EVENTS:
                meter_event = await ops_repo.get_meter_event_by_id_or_external(clean_id)
                if meter_event is None:
                    return None
                resolved_id = meter_event.id
                meter = await ops_repo.get_meter_asset_by_id_or_serial(meter_event.meter_serial)
                hes_binding = await ops_repo.get_meter_hes_binding_by_id_or_serial(
                    meter_event.meter_serial
                )
                sp_code = meter_event.service_point_id or (
                    meter.service_point_code if meter is not None else None
                )
                if sp_code:
                    service_point = await ops_repo.get_service_point_by_id_or_code(sp_code)
                    grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(sp_code)
                    if service_point is not None:
                        if service_point.premise_code:
                            premise = await ops_repo.get_premise_by_id_or_code(
                                service_point.premise_code
                            )
                        if service_point.account_number:
                            consumer = await ops_repo.get_consumer_by_id_or_account(
                                service_point.account_number
                            )
                event_delivery_refs = sorted(
                    {
                        ref
                        for ref in (
                            meter_event.id,
                            meter_event.external_event_id,
                            meter_event.feeder_id,
                            meter_event.transformer_id,
                            meter_event.escalation_group_workflow_id,
                        )
                        if ref and ref.strip()
                    }
                )
                candidate_by_id: dict[str, DeliveryLedgerEntry] = {
                    d.id: d
                    for d in await delivery_repo.find_matching_queries(
                        event_delivery_refs, limit=100
                    )
                }
                for d in await delivery_repo.find_by_source_ref_type_and_payload_contains(
                    source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER.value,
                    payload_patterns=_meter_event_cluster_patterns(
                        event_id=meter_event.id,
                        external_event_id=meter_event.external_event_id,
                    ),
                    limit=25,
                ):
                    candidate_by_id[d.id] = d
                matched_deliveries = sorted(
                    (
                        d
                        for d in candidate_by_id.values()
                        if _delivery_contains_meter_event(
                            d,
                            event_id=meter_event.id,
                            external_event_id=meter_event.external_event_id,
                        )
                    ),
                    key=lambda d: (d.created_at_utc, d.id),
                )
                for d in matched_deliveries:
                    deliveries_map[d.id] = d
                first_corr_dlv = next(
                    (
                        d
                        for d in matched_deliveries
                        if d.correlation_id and d.correlation_id.strip()
                    ),
                    None,
                )
                correlation_key = (
                    first_corr_dlv.correlation_id
                    if first_corr_dlv is not None and first_corr_dlv.correlation_id
                    else meter_event.id
                )
                if first_corr_dlv is not None and first_corr_dlv.correlation_id:
                    raw_event = await raw_repo.get_by_correlation_id(first_corr_dlv.correlation_id)
                if meter_event.escalation_group_workflow_id:
                    resolved_workflow_id = meter_event.escalation_group_workflow_id
                elif first_corr_dlv is not None:
                    resolved_workflow_id = derive_delivery_workflow_id(first_corr_dlv)
            elif clean_type is DataExplorerEntityKey.DEVICE_COMMANDS:
                device_command = await ops_repo.get_device_command_by_id_or_external(clean_id)
                if device_command is None:
                    return None
                resolved_id = device_command.id
                device_command_batch = await ops_repo.get_device_command_batch_by_id(
                    device_command.batch_id
                )
                meter = await ops_repo.get_meter_asset_by_id_or_serial(device_command.meter_serial)
                hes_binding = await ops_repo.get_meter_hes_binding_by_id_or_serial(
                    device_command.meter_serial
                )
                sp_code = device_command.service_point_code or (
                    meter.service_point_code if meter is not None else None
                )
                if sp_code:
                    service_point = await ops_repo.get_service_point_by_id_or_code(sp_code)
                    grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(sp_code)
                if service_point is not None and service_point.premise_code:
                    premise = await ops_repo.get_premise_by_id_or_code(service_point.premise_code)
                acct_num = device_command.account_number or (
                    service_point.account_number if service_point is not None else None
                )
                if acct_num:
                    consumer = await ops_repo.get_consumer_by_id_or_account(acct_num)
                if device_command_batch is not None:
                    if device_command_batch.raw_event_id:
                        raw_event = await raw_repo.get_by_id(device_command_batch.raw_event_id)
                    resolved_workflow_id = device_command_batch.temporal_workflow_id
                dlv_ids = [
                    d_id
                    for d_id in (
                        device_command.hes_delivery_ledger_id,
                        device_command.mdm_callback_delivery_id,
                    )
                    if d_id and d_id.strip()
                ]
                if dlv_ids:
                    for dlv in await delivery_repo.get_by_ids(dlv_ids):
                        deliveries_map[dlv.id] = dlv
                for dlv in await delivery_repo.find_matching_queries(
                    (
                        device_command.id,
                        device_command.batch_id,
                        device_command.external_command_id,
                    ),
                    limit=25,
                ):
                    if _delivery_contains_device_command(
                        dlv,
                        command_id=device_command.id,
                        external_command_id=device_command.external_command_id,
                        hes_delivery_ledger_id=device_command.hes_delivery_ledger_id,
                        mdm_callback_delivery_id=device_command.mdm_callback_delivery_id,
                    ):
                        deliveries_map[dlv.id] = dlv
                correlation_key = (
                    raw_event.correlation_id
                    if raw_event is not None and raw_event.correlation_id
                    else device_command.batch_id
                )

            traces: tuple[TraceLineageItemDTO, ...] = ()
            if correlation_key:
                traces = tuple(
                    await trace_repo.find_traces_by_correlation_id(correlation_key, limit=50)
                )
            return RecordDetailSnapshot(
                entity_type=clean_type,
                record_id=resolved_id,
                consumer=consumer,
                premise=premise,
                service_point=service_point,
                meter_asset=meter,
                hes_binding=hes_binding,
                grid_topology=grid_topology,
                service_order=service_order,
                work_order=work_order,
                meter_event=meter_event,
                device_command=device_command,
                device_command_batch=device_command_batch,
                raw_event=raw_event,
                batches=tuple(batches_map.values()),
                deliveries=tuple(deliveries_map.values()),
                gem_entries=gem_entries,
                traces=traces,
                workflow_id=resolved_workflow_id,
            )

    async def get_workflow_pipeline_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        """Resolve batch inbound audit, outbound deliveries, and record list for one workflow run."""
        clean_wf = workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        corr_id = _extract_workflow_correlation_id(clean_wf)
        async with self._read_only_snapshot_session() as session:
            ops_repo = SqlAlchemyOpsReadRepository(session)
            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            sync_repo = SqlAlchemySyncRunRepository(session)
            cmd_batch = await ops_repo.get_device_command_batch_by_workflow_id(clean_wf)
            if cmd_batch is not None:
                raw_event = (
                    await raw_repo.get_by_id(cmd_batch.raw_event_id)
                    if cmd_batch.raw_event_id
                    else await raw_repo.get_by_correlation_id(corr_id)
                )
                query_keys = [cmd_batch.id, clean_wf]
                if raw_event is not None and raw_event.correlation_id:
                    query_keys.append(raw_event.correlation_id)
                candidate_deliveries = await delivery_repo.find_matching_queries(
                    tuple(query_keys), limit=100
                )
                deliveries = tuple(
                    d
                    for d in candidate_deliveries
                    if d.source_ref_type == DeliverySourceRefType.DEVICE_COMMAND_BATCH
                    and d.source_ref_id == cmd_batch.id
                )
                commands = await ops_repo.list_device_commands(
                    batch_id=cmd_batch.id,
                    limit=_MAX_WORKFLOW_BATCH_RECORDS,
                    offset=0,
                )
                dlv_status_by_id: dict[str, str] = {d.id: d.status.value for d in deliveries}
                missing_dlv_ids = [
                    cmd.hes_delivery_ledger_id
                    for cmd in commands
                    if cmd.hes_delivery_ledger_id is not None
                    and cmd.hes_delivery_ledger_id not in dlv_status_by_id
                ]
                if missing_dlv_ids:
                    for dlv in await delivery_repo.get_by_ids(missing_dlv_ids):
                        dlv_status_by_id[dlv.id] = dlv.status.value
                cmd_records = tuple(
                    WorkflowPipelineBatchRecord(
                        entity_key=DataExplorerEntityKey.DEVICE_COMMANDS.value,
                        record_id=cmd.id,
                        display_key=cmd.meter_serial,
                        meter_serial=cmd.meter_serial,
                        summary=(
                            cmd.outcome_detail
                            or (cmd.outcome_reason_code.value if cmd.outcome_reason_code else None)
                        ),
                        status=cmd.status.value,
                        delivery_status=(
                            dlv_status_by_id.get(cmd.hes_delivery_ledger_id, "UNKNOWN")
                            if cmd.hes_delivery_ledger_id is not None
                            else ("SKIPPED" if cmd.is_terminal else "PENDING")
                        ),
                    )
                    for cmd in commands
                )
                effective_corr = (
                    raw_event.correlation_id
                    if raw_event is not None and raw_event.correlation_id
                    else corr_id
                )
                return WorkflowPipelineContext(
                    correlation_id=effective_corr,
                    raw_event=raw_event,
                    deliveries=deliveries,
                    batch_records=cmd_records,
                )

            if clean_wf.startswith("sync:"):
                sync_corr = await sync_repo.get_correlation_id_by_workflow_id(clean_wf)
                if sync_corr and sync_corr.strip():
                    corr_id = sync_corr.strip()
            raw_event = await raw_repo.get_by_correlation_id(corr_id)
            if raw_event is None and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_correlation_id(clean_wf)

            deliveries_list = await delivery_repo.find_matching_queries(
                (corr_id, clean_wf), limit=50
            )
            deliveries = tuple(deliveries_list)
            batch_records = _extract_workflow_batch_records(
                deliveries=deliveries,
                raw_event=raw_event,
                workflow_type=workflow_type,
            )
            return WorkflowPipelineContext(
                correlation_id=corr_id,
                raw_event=raw_event,
                deliveries=deliveries,
                batch_records=batch_records,
            )
