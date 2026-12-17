"""Shared record-detail loader protocol, DTOs, and MeterEvent/DeviceCommand loaders."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from api.adapters.sqlalchemy_ops_store._jsonb_patterns import meter_event_cluster_patterns
from api.ops_matchers import delivery_contains_device_command, delivery_contains_meter_event
from api.ports import derive_delivery_workflow_id
from audit import RawEventAudit, SqlAlchemyRawEventAuditRepository
from delivery_ledger import DeliveryLedgerEntry, SqlAlchemyDeliveryLedgerRepository
from energy_canonical import (
    BatchManifest,
    Consumer,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    GemEntityType,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from energy_store import SqlAlchemyOpsReadRepository
from entity_map import GlobalEntityMapEntry, SqlAlchemyGlobalEntityMapRepository


@dataclass(frozen=True)
class _RecordDetailRepos:
    """Session-bound repositories shared across entity record-detail loaders."""

    ops_repo: SqlAlchemyOpsReadRepository
    delivery_repo: SqlAlchemyDeliveryLedgerRepository
    raw_repo: SqlAlchemyRawEventAuditRepository
    gem_repo: SqlAlchemyGlobalEntityMapRepository


@dataclass(frozen=True)
class _RecordDetailResult:
    """Immutable entity-specific fields resolved by a RecordDetailLoader."""

    resolved_id: str
    correlation_key: str | None = None
    workflow_id: str | None = None
    consumer: Consumer | None = None
    premise: Premise | None = None
    service_point: ServicePoint | None = None
    meter_asset: MeterAsset | None = None
    hes_binding: MeterHesBinding | None = None
    grid_topology: GridTopology | None = None
    service_order: ServiceOrder | None = None
    work_order: WorkOrder | None = None
    meter_event: MeterEvent | None = None
    device_command: DeviceCommand | None = None
    device_command_batch: DeviceCommandBatch | None = None
    raw_event: RawEventAudit | None = None
    batches: tuple[BatchManifest, ...] = ()
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    gem_entries: tuple[GlobalEntityMapEntry, ...] = ()


class RecordDetailLoader(Protocol):
    """Typed strategy interface for resolving a single Data Explorer entity detail snapshot."""

    async def __call__(
        self, repos: _RecordDetailRepos, clean_id: str
    ) -> _RecordDetailResult | None: ...


async def load_meter_event_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    """Load MeterEvent detail along with topology, premise/consumer, deliveries, and raw event."""
    meter_event = await repos.ops_repo.get_meter_event_by_id_or_external(clean_id)
    if meter_event is None:
        return None
    meter = await repos.ops_repo.get_meter_asset_by_id_or_serial(meter_event.meter_serial)
    hes_binding = await repos.ops_repo.get_meter_hes_binding_by_id_or_serial(
        meter_event.meter_serial
    )
    service_point: ServicePoint | None = None
    grid_topology: GridTopology | None = None
    premise: Premise | None = None
    consumer: Consumer | None = None
    sp_code = meter_event.service_point_id or (
        meter.service_point_code if meter is not None else None
    )
    if sp_code:
        service_point = await repos.ops_repo.get_service_point_by_id_or_code(sp_code)
        grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(sp_code)
        if service_point is not None:
            if service_point.premise_code:
                premise = await repos.ops_repo.get_premise_by_id_or_code(service_point.premise_code)
            if service_point.account_number:
                consumer = await repos.ops_repo.get_consumer_by_id_or_account(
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
        for d in await repos.delivery_repo.find_matching_queries(event_delivery_refs, limit=100)
    }
    for d in await repos.delivery_repo.find_by_source_ref_type_and_payload_contains(
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER.value,
        payload_patterns=meter_event_cluster_patterns(
            event_id=meter_event.id,
            external_event_id=meter_event.external_event_id,
        ),
        limit=25,
    ):
        candidate_by_id[d.id] = d
    matched_deliveries = tuple(
        sorted(
            (
                d
                for d in candidate_by_id.values()
                if delivery_contains_meter_event(
                    d,
                    event_id=meter_event.id,
                    external_event_id=meter_event.external_event_id,
                )
            ),
            key=lambda d: (d.created_at_utc, d.id),
        )
    )
    first_corr_dlv = next(
        (d for d in matched_deliveries if d.correlation_id and d.correlation_id.strip()),
        None,
    )
    correlation_key = (
        first_corr_dlv.correlation_id
        if first_corr_dlv is not None and first_corr_dlv.correlation_id
        else meter_event.id
    )
    raw_event: RawEventAudit | None = None
    if first_corr_dlv is not None and first_corr_dlv.correlation_id:
        raw_event = await repos.raw_repo.get_by_correlation_id(first_corr_dlv.correlation_id)
    resolved_workflow_id: str | None = None
    if meter_event.escalation_group_workflow_id:
        resolved_workflow_id = meter_event.escalation_group_workflow_id
    elif first_corr_dlv is not None:
        resolved_workflow_id = derive_delivery_workflow_id(first_corr_dlv)

    return _RecordDetailResult(
        resolved_id=meter_event.id,
        correlation_key=correlation_key,
        workflow_id=resolved_workflow_id,
        consumer=consumer,
        premise=premise,
        service_point=service_point,
        meter_asset=meter,
        hes_binding=hes_binding,
        grid_topology=grid_topology,
        meter_event=meter_event,
        raw_event=raw_event,
        deliveries=matched_deliveries,
    )


async def load_device_command_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    """Load DeviceCommand detail with batch, meter/topology, deliveries, and raw event."""
    device_command = await repos.ops_repo.get_device_command_by_id_or_external(clean_id)
    if device_command is None:
        return None
    device_command_batch = await repos.ops_repo.get_device_command_batch_by_id(
        device_command.batch_id
    )
    meter = await repos.ops_repo.get_meter_asset_by_id_or_serial(device_command.meter_serial)
    hes_binding = await repos.ops_repo.get_meter_hes_binding_by_id_or_serial(
        device_command.meter_serial
    )
    service_point: ServicePoint | None = None
    grid_topology: GridTopology | None = None
    premise: Premise | None = None
    consumer: Consumer | None = None
    sp_code = device_command.service_point_code or (
        meter.service_point_code if meter is not None else None
    )
    if sp_code:
        service_point = await repos.ops_repo.get_service_point_by_id_or_code(sp_code)
        grid_topology = await repos.ops_repo.get_grid_topology_by_id_or_sp_code(sp_code)
    if service_point is not None and service_point.premise_code:
        premise = await repos.ops_repo.get_premise_by_id_or_code(service_point.premise_code)
    acct_num = device_command.account_number or (
        service_point.account_number if service_point is not None else None
    )
    if acct_num:
        consumer = await repos.ops_repo.get_consumer_by_id_or_account(acct_num)

    raw_event: RawEventAudit | None = None
    resolved_workflow_id: str | None = None
    if device_command_batch is not None:
        if device_command_batch.raw_event_id:
            raw_event = await repos.raw_repo.get_by_id(device_command_batch.raw_event_id)
        resolved_workflow_id = device_command_batch.temporal_workflow_id

    deliveries_map: dict[str, DeliveryLedgerEntry] = {}
    dlv_ids = [
        d_id
        for d_id in (
            device_command.hes_delivery_ledger_id,
            device_command.mdm_callback_delivery_id,
        )
        if d_id and d_id.strip()
    ]
    if dlv_ids:
        for dlv in await repos.delivery_repo.get_by_ids(dlv_ids):
            deliveries_map[dlv.id] = dlv
    for dlv in await repos.delivery_repo.find_matching_queries(
        (
            device_command.id,
            device_command.batch_id,
            device_command.external_command_id,
        ),
        limit=25,
    ):
        if delivery_contains_device_command(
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
    return _RecordDetailResult(
        resolved_id=device_command.id,
        correlation_key=correlation_key,
        workflow_id=resolved_workflow_id,
        consumer=consumer,
        premise=premise,
        service_point=service_point,
        meter_asset=meter,
        hes_binding=hes_binding,
        grid_topology=grid_topology,
        device_command=device_command,
        device_command_batch=device_command_batch,
        raw_event=raw_event,
        deliveries=tuple(deliveries_map.values()),
    )


async def load_service_order_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    """Load ServiceOrder detail along with GEM entries, deliveries, and raw event."""
    service_order = await repos.ops_repo.get_service_order_by_id_or_external(clean_id)
    if service_order is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(service_order.source_event_id)
        if service_order.source_event_id
        else None
    )
    gem_entries = tuple(
        await repos.gem_repo.list_for_canonical(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id=service_order.id,
        )
    )
    deliveries_map: dict[str, DeliveryLedgerEntry] = {
        d.id: d
        for d in await repos.delivery_repo.find_matching_queries(
            (service_order.id, service_order.external_order_id, service_order.correlation_id or ""),
            limit=25,
        )
    }
    return _RecordDetailResult(
        resolved_id=service_order.id,
        correlation_key=service_order.correlation_id or service_order.id,
        service_order=service_order,
        raw_event=raw_event,
        deliveries=tuple(deliveries_map.values()),
        gem_entries=gem_entries,
    )


async def load_work_order_detail(
    repos: _RecordDetailRepos, clean_id: str
) -> _RecordDetailResult | None:
    """Load WorkOrder detail along with GEM entries, deliveries, and raw event."""
    work_order = await repos.ops_repo.get_work_order_by_id_or_external(clean_id)
    if work_order is None:
        return None
    raw_event = (
        await repos.raw_repo.get_by_id(work_order.source_event_id)
        if work_order.source_event_id
        else None
    )
    gem_entries = tuple(
        await repos.gem_repo.list_for_canonical(
            entity_type=GemEntityType.WORK_ORDER,
            canonical_id=work_order.id,
        )
    )
    deliveries_map: dict[str, DeliveryLedgerEntry] = {
        d.id: d
        for d in await repos.delivery_repo.find_matching_queries(
            (work_order.id, work_order.external_work_order_id, work_order.correlation_id or ""),
            limit=25,
        )
    }
    return _RecordDetailResult(
        resolved_id=work_order.id,
        correlation_key=work_order.correlation_id or work_order.id,
        work_order=work_order,
        raw_event=raw_event,
        deliveries=tuple(deliveries_map.values()),
        gem_entries=gem_entries,
    )
