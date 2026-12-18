"""Single-session cross-entity Energy lineage snapshot resolver for the Operations Cockpit."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from delivery_ledger import DeliveryLedgerEntry, SqlAlchemyDeliveryLedgerRepository
from energy.api.adapters.sqlalchemy_energy_ops_store._jsonb_patterns import (
    meter_event_cluster_patterns,
)
from energy.api.ops_matchers import delivery_contains_meter_event
from energy.api.ports import LineageDbSnapshot
from energy.entities.models import (
    BatchManifest,
    DeliverySourceRefType,
    ExtractionJob,
    MeterEvent,
    ServiceOrder,
    WorkOrder,
)
from energy.entities.repositories import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyOpsReadRepository,
)
from strace import SqlAlchemyTraceRepository, TraceLineageItemDTO


def _discover_correlation_id(
    *,
    direct_batch: BatchManifest | None,
    extraction_job: ExtractionJob | None,
    service_order: ServiceOrder | None,
    work_order: WorkOrder | None,
    deliveries_map: dict[str, DeliveryLedgerEntry],
) -> str | None:
    if direct_batch is not None and direct_batch.correlation_id:
        return direct_batch.correlation_id
    if extraction_job is not None:
        return extraction_job.correlation_id
    if service_order is not None and service_order.correlation_id:
        return service_order.correlation_id
    if work_order is not None and work_order.correlation_id:
        return work_order.correlation_id
    if deliveries_map:
        return next(
            (
                d.correlation_id
                for d in deliveries_map.values()
                if d.correlation_id and d.correlation_id.strip()
            ),
            None,
        )
    return None


async def _link_meter_event_deliveries(
    *,
    delivery_repo: SqlAlchemyDeliveryLedgerRepository,
    meter_events_map: dict[str, MeterEvent],
    deliveries_map: dict[str, DeliveryLedgerEntry],
    clean_query: str,
) -> None:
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
            if ref and ref.strip() and ref != clean_query
        }
    )
    if event_delivery_refs:
        event_candidates = await delivery_repo.find_matching_queries(
            event_delivery_refs[:50], limit=100
        )
        for d in event_candidates:
            if any(
                delivery_contains_meter_event(
                    d, event_id=ev.id, external_event_id=ev.external_event_id
                )
                for ev in meter_events_map.values()
            ):
                deliveries_map[d.id] = d
    for ev in list(meter_events_map.values())[:10]:
        already_linked = any(
            delivery_contains_meter_event(d, event_id=ev.id, external_event_id=ev.external_event_id)
            for d in deliveries_map.values()
        )
        if already_linked:
            continue
        cluster_matches = await delivery_repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER.value,
            payload_patterns=meter_event_cluster_patterns(
                event_id=ev.id,
                external_event_id=ev.external_event_id,
            ),
            limit=10,
        )
        for d in cluster_matches:
            deliveries_map[d.id] = d


async def search_lineage_snapshot(session: AsyncSession, query: str) -> LineageDbSnapshot:
    """Execute all <2s lineage lookups & correlation cross-links inside ONE DB session."""
    clean = query.strip()
    if not clean:
        return LineageDbSnapshot()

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
            (ev for ev in meter_events_map.values() if clean in (ev.id, ev.external_event_id)),
            None,
        )
        distinct_serials = {ev.meter_serial for ev in meter_events_map.values()}
        primary_event = (
            direct_event
            if direct_event is not None
            else (next(iter(meter_events_map.values())) if len(distinct_serials) == 1 else None)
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
                    service_point = await ops_repo.get_service_point_by_id_or_code(event_sp_code)
                if grid_topology is None:
                    grid_topology = await ops_repo.get_grid_topology_by_id_or_sp_code(event_sp_code)

    service_orders = await ops_repo.find_service_orders_matching(clean, limit=5)
    work_orders = await ops_repo.find_work_orders_matching(clean, limit=5)
    service_order = service_orders[0] if service_orders else None
    work_order = work_orders[0] if work_orders else None

    discovered_corr = _discover_correlation_id(
        direct_batch=direct_batch,
        extraction_job=extraction_job,
        service_order=service_order,
        work_order=work_order,
        deliveries_map=deliveries_map,
    )

    if discovered_corr and discovered_corr != clean:
        if extraction_job is None:
            extraction_job = await job_repo.get_job_by_correlation_id(discovered_corr)
        for b in await ops_repo.list_batches(correlation_id=discovered_corr, limit=25):
            batches_map[b.id] = b
        for d in await delivery_repo.find_matching_queries((discovered_corr,), limit=25):
            deliveries_map[d.id] = d

    if meter_asset is not None and meter_asset.meter_serial != clean:
        for ev in await ops_repo.find_meter_events_matching(meter_asset.meter_serial, limit=25):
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

    await _link_meter_event_deliveries(
        delivery_repo=delivery_repo,
        meter_events_map=meter_events_map,
        deliveries_map=deliveries_map,
        clean_query=clean,
    )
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
