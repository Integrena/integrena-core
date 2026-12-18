"""Open-Closed Energy Data Explorer record-detail registry and master-data/order loaders."""

from __future__ import annotations

from types import MappingProxyType

from sqlalchemy.ext.asyncio import AsyncSession

from audit import SqlAlchemyRawEventAuditRepository
from delivery_ledger import DeliveryLedgerEntry, SqlAlchemyDeliveryLedgerRepository
from energy.api.adapters.sqlalchemy_energy_ops_store._record_detail_ops import (
    RecordDetailLoader,
    _RecordDetailRepos,
    _RecordDetailResult,
    load_device_command_detail,
    load_meter_event_detail,
    load_service_order_detail,
    load_work_order_detail,
)
from energy.api.ports import DataExplorerEntityKey, RecordDetailSnapshot
from energy.entities.models import (
    BatchManifest,
    Consumer,
    DeliverySourceRefType,
    GemEntityType,
    GridTopology,
    Premise,
    ServicePoint,
)
from energy.entities.repositories import SqlAlchemyOpsReadRepository
from entity_map import SqlAlchemyGlobalEntityMapRepository
from strace import SqlAlchemyTraceRepository, TraceLineageItemDTO


async def _load_consumer_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    consumer = await repos.ops_repo.get_consumer_by_id_or_account(clean_id)
    if consumer is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(consumer.source_event_id)
        if consumer.source_event_id
        else None
    )
    return _RecordDetailResult(
        resolved_id=consumer.id,
        correlation_key=consumer.account_number,
        consumer=consumer,
        raw_event=raw_event,
    )


async def _load_premise_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    premise = await repos.ops_repo.get_premise_by_id_or_code(clean_id)
    if premise is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(premise.source_event_id) if premise.source_event_id else None
    )
    return _RecordDetailResult(
        resolved_id=premise.id,
        correlation_key=premise.premise_code,
        premise=premise,
        raw_event=raw_event,
    )


async def _load_service_point_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    service_point = await repos.ops_repo.get_service_point_by_id_or_code(clean_id)
    if service_point is None:
        return None
    premise: Premise | None = None
    if service_point.premise_code:
        premise = await repos.ops_repo.get_premise_by_id_or_code(service_point.premise_code)
    consumer: Consumer | None = None
    if service_point.account_number:
        consumer = await repos.ops_repo.get_consumer_by_id_or_account(service_point.account_number)
    grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(
        service_point.service_point_code
    )
    raw_event = (
        await repos.raw_repo.get_by_id(service_point.source_event_id)
        if service_point.source_event_id
        else None
    )
    return _RecordDetailResult(
        resolved_id=service_point.id,
        correlation_key=service_point.service_point_code,
        consumer=consumer,
        premise=premise,
        service_point=service_point,
        grid_topology=grid_topology,
        raw_event=raw_event,
    )


async def _load_meter_asset_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    meter = await repos.ops_repo.get_meter_asset_by_id_or_serial(clean_id)
    if meter is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(meter.source_event_id) if meter.source_event_id else None
    )
    hes_binding = await repos.ops_repo.get_meter_hes_binding_by_id_or_serial(meter.meter_serial)
    service_point: ServicePoint | None = None
    grid_topology: GridTopology | None = None
    if meter.service_point_code:
        service_point = await repos.ops_repo.get_service_point_by_id_or_code(
            meter.service_point_code
        )
        grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(
            meter.service_point_code
        )
    gem_entries = tuple(
        await repos.gem_repo.list_for_canonical(
            entity_type=GemEntityType.METER_ASSET,
            canonical_id=meter.meter_serial,
        )
    )
    deliveries_map: dict[str, DeliveryLedgerEntry] = {
        d.id: d
        for d in await repos.delivery_repo.find_matching_queries(
            (meter.id, meter.meter_serial), limit=25
        )
    }
    batches_map: dict[str, BatchManifest] = {}
    batch_ids = sorted(
        {
            d.source_ref_id
            for d in deliveries_map.values()
            if d.source_ref_type == DeliverySourceRefType.BATCH
        }
    )
    if batch_ids:
        for linked_batch in await repos.ops_repo.list_batches_by_ids(batch_ids):
            batches_map[linked_batch.id] = linked_batch
    for b in await repos.ops_repo.list_batches(correlation_id=meter.meter_serial, limit=10):
        batches_map[b.id] = b
    return _RecordDetailResult(
        resolved_id=meter.id,
        correlation_key=meter.meter_serial,
        service_point=service_point,
        meter_asset=meter,
        hes_binding=hes_binding,
        grid_topology=grid_topology,
        raw_event=raw_event,
        batches=tuple(batches_map.values()),
        deliveries=tuple(deliveries_map.values()),
        gem_entries=gem_entries,
    )


async def _load_hes_binding_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    hes_binding = await repos.ops_repo.get_meter_hes_binding_by_id_or_serial(clean_id)
    if hes_binding is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(hes_binding.source_event_id)
        if hes_binding.source_event_id
        else None
    )
    meter = await repos.ops_repo.get_meter_asset_by_id_or_serial(hes_binding.meter_serial)
    return _RecordDetailResult(
        resolved_id=hes_binding.id,
        correlation_key=hes_binding.meter_serial,
        meter_asset=meter,
        hes_binding=hes_binding,
        raw_event=raw_event,
    )


async def _load_grid_topology_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(clean_id)
    if grid_topology is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(grid_topology.source_event_id)
        if grid_topology.source_event_id
        else None
    )
    service_point = await repos.ops_repo.get_service_point_by_id_or_code(
        grid_topology.service_point_code
    )
    return _RecordDetailResult(
        resolved_id=grid_topology.id,
        correlation_key=grid_topology.service_point_code,
        service_point=service_point,
        grid_topology=grid_topology,
        raw_event=raw_event,
    )


_ENTITY_ALIAS_MAP: MappingProxyType[str, DataExplorerEntityKey] = MappingProxyType(
    {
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
)

_DETAIL_LOADERS: MappingProxyType[DataExplorerEntityKey, RecordDetailLoader] = MappingProxyType(
    {
        DataExplorerEntityKey.CONSUMERS: _load_consumer_detail,
        DataExplorerEntityKey.PREMISES: _load_premise_detail,
        DataExplorerEntityKey.SERVICE_POINTS: _load_service_point_detail,
        DataExplorerEntityKey.METER_ASSETS: _load_meter_asset_detail,
        DataExplorerEntityKey.METER_HES_BINDINGS: _load_hes_binding_detail,
        DataExplorerEntityKey.GRID_TOPOLOGY: _load_grid_topology_detail,
        DataExplorerEntityKey.SERVICE_ORDERS: load_service_order_detail,
        DataExplorerEntityKey.WORK_ORDERS: load_work_order_detail,
        DataExplorerEntityKey.METER_EVENTS: load_meter_event_detail,
        DataExplorerEntityKey.DEVICE_COMMANDS: load_device_command_detail,
    }
)


def resolve_record_detail_loader(
    entity_type: str,
) -> tuple[DataExplorerEntityKey, RecordDetailLoader] | None:
    """Resolve an entity type alias to its canonical key and loader before opening a DB session."""
    clean_type = _ENTITY_ALIAS_MAP.get(entity_type.strip().lower())
    if clean_type is None:
        return None
    loader = _DETAIL_LOADERS.get(clean_type)
    if loader is None:
        return None
    return (clean_type, loader)


async def get_record_detail_snapshot(
    session: AsyncSession,
    *,
    entity_type: str,
    record_id: str,
    resolved: tuple[DataExplorerEntityKey, RecordDetailLoader] | None = None,
) -> RecordDetailSnapshot | None:
    """Resolve a canonical entity detail snapshot via the Open-Closed loader registry."""
    clean_id = record_id.strip()
    pair = resolved if resolved is not None else resolve_record_detail_loader(entity_type)
    if pair is None or not clean_id:
        return None
    clean_type, loader = pair
    repos = _RecordDetailRepos(
        ops_repo=SqlAlchemyOpsReadRepository(session),
        delivery_repo=SqlAlchemyDeliveryLedgerRepository(session),
        raw_repo=SqlAlchemyRawEventAuditRepository(session),
        gem_repo=SqlAlchemyGlobalEntityMapRepository(session),
    )
    loaded = await loader(repos, clean_id)
    if loaded is None:
        return None
    traces: tuple[TraceLineageItemDTO, ...] = ()
    if loaded.correlation_key:
        trace_repo = SqlAlchemyTraceRepository(session)
        traces = tuple(
            await trace_repo.find_traces_by_correlation_id(loaded.correlation_key, limit=50)
        )
    return RecordDetailSnapshot(
        entity_type=clean_type,
        record_id=loaded.resolved_id,
        consumer=loaded.consumer,
        premise=loaded.premise,
        service_point=loaded.service_point,
        meter_asset=loaded.meter_asset,
        hes_binding=loaded.hes_binding,
        grid_topology=loaded.grid_topology,
        service_order=loaded.service_order,
        work_order=loaded.work_order,
        meter_event=loaded.meter_event,
        device_command=loaded.device_command,
        device_command_batch=loaded.device_command_batch,
        raw_event=loaded.raw_event,
        batches=loaded.batches,
        deliveries=loaded.deliveries,
        gem_entries=loaded.gem_entries,
        traces=traces,
        workflow_id=loaded.workflow_id,
    )
