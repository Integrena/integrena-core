"""Focused SRP unit tests for Data Explorer spec resolution, PII maskers, and detail serializers."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from energy_api_plugin.application.data_explorer import (
    default_entity_handler_registry,
    resolve_entity_spec,
    resolve_entity_spec_for_canonical_type,
)
from energy_api_plugin.application.data_explorer.serializers import (
    mask_address,
    mask_email,
    mask_name,
    mask_phone,
    to_json_scalar,
)
from energy_api_plugin.ports import DataExplorerEntityKey, RecordDetailSnapshot
from energy_canonical import (
    CanonicalSyncEntityType,
    CommodityType,
    Consumer,
    ConsumerType,
    GridTopology,
    MeterAsset,
    MeterHesBinding,
    MeterLifecycleStatus,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    ServicePoint,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from http_api import PiiVisibilityMode

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.mark.unit
def test_data_explorer_resolves_entity_specs() -> None:
    assert resolve_entity_spec(DataExplorerEntityKey.CONSUMERS) is not None
    assert resolve_entity_spec("CONSUMERS") is not None
    assert resolve_entity_spec("unknown_key") is None

    assert resolve_entity_spec_for_canonical_type(CanonicalSyncEntityType.METER_ASSET) is not None
    assert resolve_entity_spec_for_canonical_type("meter_asset") is not None
    assert resolve_entity_spec_for_canonical_type("nonexistent") is None


@pytest.mark.unit
def test_data_explorer_masks_pii_scalars() -> None:
    assert mask_name("   ") == "***"
    assert mask_email("invalid-email") == "***"
    assert mask_email("a@example.com") == "a***@example.com"
    assert mask_phone("12") == "***-***-***"
    assert mask_address("Main") == "***"
    assert mask_address("100 Oak Ave") == "*** Oak Ave"


@pytest.mark.unit
def test_data_explorer_converts_scalars_to_json() -> None:
    assert to_json_scalar(date(2026, 6, 1)) == "2026-06-01"
    assert to_json_scalar(datetime(2026, 6, 1, 12, 0)) == "2026-06-01T12:00:00+00:00"
    assert to_json_scalar(datetime(2026, 6, 1, 12, 0, tzinfo=UTC)) == "2026-06-01T12:00:00+00:00"
    assert to_json_scalar(Decimal("42.5")) == 42.5
    fallback = to_json_scalar(object())
    assert isinstance(fallback, str) and fallback.startswith("<object")


@pytest.mark.unit
def test_detail_serializers_cover_all_canonical_entity_types() -> None:
    consumer = Consumer.create(
        account_number="ACC-1",
        full_name="Jane Doe",
        consumer_type=ConsumerType.RESIDENTIAL,
        source_connection_id="ig_con_c",
    ).unwrap()
    premise = Premise.create(
        premise_code="PRM-1",
        street_address="100 Main St",
        premise_type=PremiseType.RESIDENTIAL,
        latitude=Decimal("30.1"),
        longitude=Decimal("-97.7"),
        source_connection_id="ig_con_p",
    ).unwrap()
    sp = ServicePoint.create(
        service_point_code="SP-1",
        premise_code="PRM-1",
        commodity_type=CommodityType.ELECTRIC,
        source_connection_id="ig_con_sp",
    ).unwrap()
    meter = MeterAsset(
        id="ig_mtr_1",
        meter_serial="MTR-1",
        iana_timezone="America/Chicago",
        effective_from_utc=_NOW,
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        source_connection_id="ig_con_m",
    )
    binding = MeterHesBinding.create(
        meter_serial="MTR-1",
        hes_vendor="itron",
        hes_endpoint_key="ep-1",
        hes_device_id="dev-1",
        source_connection_id="ig_con_b",
    ).unwrap()
    topo = GridTopology.create(
        service_point_code="SP-1",
        phase_configuration=PhaseConfiguration.A,
        source_connection_id="ig_con_t",
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id="SO-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.REMOTE_CONNECT,
        status=ServiceOrderStatus.RECEIVED,
        requested_at_utc=_NOW,
        source_connection_id="ig_con_so",
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id="WO-1",
        service_point_id="SP-1",
        work_type="INSPECT",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.NORMAL,
        created_at_utc=_NOW,
        source_connection_id="ig_con_wo",
    ).unwrap()

    cases = [
        (
            DataExplorerEntityKey.CONSUMERS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.CONSUMERS,
                record_id=consumer.id,
                consumer=consumer,
            ),
            "ig_con_c",
        ),
        (
            DataExplorerEntityKey.PREMISES,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.PREMISES,
                record_id=premise.id,
                premise=premise,
            ),
            "ig_con_p",
        ),
        (
            DataExplorerEntityKey.SERVICE_POINTS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.SERVICE_POINTS,
                record_id=sp.id,
                service_point=sp,
            ),
            "ig_con_sp",
        ),
        (
            DataExplorerEntityKey.METER_ASSETS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.METER_ASSETS,
                record_id=meter.id,
                meter_asset=meter,
            ),
            "ig_con_m",
        ),
        (
            DataExplorerEntityKey.METER_HES_BINDINGS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.METER_HES_BINDINGS,
                record_id=binding.id,
                hes_binding=binding,
            ),
            "ig_con_b",
        ),
        (
            DataExplorerEntityKey.GRID_TOPOLOGY,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.GRID_TOPOLOGY,
                record_id=topo.id,
                grid_topology=topo,
            ),
            "ig_con_t",
        ),
        (
            DataExplorerEntityKey.SERVICE_ORDERS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.SERVICE_ORDERS,
                record_id=so.id,
                service_order=so,
            ),
            "ig_con_so",
        ),
        (
            DataExplorerEntityKey.WORK_ORDERS,
            RecordDetailSnapshot(
                entity_type=DataExplorerEntityKey.WORK_ORDERS,
                record_id=wo.id,
                work_order=wo,
            ),
            "ig_con_wo",
        ),
    ]
    registry = default_entity_handler_registry()
    for key, snap, expected_conn in cases:
        spec = resolve_entity_spec(key)
        assert spec is not None
        assert registry.extract_source_connection_id(spec.entity_key, snap) == expected_conn
        row = registry.serialize_detail(
            spec.entity_key, snap, visibility_mode=PiiVisibilityMode.MASKED
        )
        assert len(row.fields) > 0

    empty_spec = resolve_entity_spec(DataExplorerEntityKey.PREMISES)
    assert empty_spec is not None
    empty_snap = RecordDetailSnapshot(
        entity_type=DataExplorerEntityKey.PREMISES,
        record_id="missing",
    )
    assert registry.extract_source_connection_id(empty_spec.entity_key, empty_snap) is None
    assert (
        registry.serialize_detail(
            empty_spec.entity_key, empty_snap, visibility_mode=PiiVisibilityMode.MASKED
        ).fields
        == ()
    )
