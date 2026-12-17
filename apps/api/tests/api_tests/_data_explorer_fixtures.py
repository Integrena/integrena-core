"""Shared fixture builders for Data Explorer HTTP and PII test modules."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pyarrow as pa

from api import ApiRuntime, create_app
from api.adapters import ParquetSilverQueryAdapter
from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from energy_ami.schemas.arrow_schemas import SILVER_READINGS_SCHEMA, table_to_parquet_bytes
from energy_api_plugin import EnergyDeliveryWorkflowIdResolver
from energy_canonical import (
    BatchManifest,
    CommodityType,
    Consumer,
    ConsumerType,
    DeliverySourceRefType,
    GridTopology,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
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
from http_api import ApiPluginRuntimeExtensions

from ._fakes import FakeObjectStorage, InMemoryOpsStore, OidcTestHarness


def silver_parquet_bytes() -> bytes:
    """Build a minimal valid 1-row Silver interval readings Parquet payload."""
    now = datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    table = pa.Table.from_pydict(
        {
            "meter_serial": ["LG-100001"],
            "service_point_id": ["SP-100"],
            "premise_id": ["PREM-100"],
            "feeder_id": ["FDR-10"],
            "transformer_id": ["TX-10"],
            "profile_type": ["INTERVAL_LOAD"],
            "obis_code": ["1-0:1.8.0"],
            "reading_kind": ["ACTIVE_ENERGY_IMPORT"],
            "tariff_tier": [0],
            "captured_at_utc": [now],
            "measured_at_utc": [now],
            "interval_start_utc": [now],
            "local_timestamp": ["2026-06-01T00:15:00Z"],
            "is_dst_transition": [False],
            "value": [Decimal("12.500000")],
            "raw_value": [Decimal("12.500000")],
            "consumption_delta": [Decimal("12.500000")],
            "multiplier": [Decimal("1.000000")],
            "unit": ["kWh"],
            "revision": [1],
            "status_word": [0],
            "reading_reason": [1],
            "data_source": [1],
            "voltage_v": [240.0],
            "quality_flag": ["VALIDATED"],
            "source_hes": ["landis_gyr"],
            "source_batch_id": ["ig_bat_exp_1"],
            "original_batch_id": ["ig_bat_exp_1"],
            "raw_byte_offset": [0],
            "raw_byte_length": [40],
        },
        schema=SILVER_READINGS_SCHEMA,
    )
    return table_to_parquet_bytes(table)


def build_explorer_app() -> tuple[OidcTestHarness, InMemoryOpsStore, httpx.AsyncClient]:
    """Assemble an in-memory FastAPI ASGI client seeded with full CIM lineage and Silver Parquet."""
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    harness = OidcTestHarness()
    consumer = Consumer.create(
        account_number="ACCT-100",
        full_name="Elena Rostova",
        consumer_type=ConsumerType.RESIDENTIAL,
        email="elena.rostova@utility.test",
        phone="+1-512-555-0199",
        billing_cycle="CYCLE-01",
    ).unwrap()
    premise = Premise.create(
        premise_code="PREM-100",
        street_address="1042 Maple Ridge Dr",
        city="Austin",
        state_region="TX",
        postal_code="78758",
        premise_type=PremiseType.RESIDENTIAL,
        latitude=Decimal("30.3821"),
        longitude=Decimal("-97.7052"),
    ).unwrap()
    service_point = ServicePoint.create(
        service_point_code="SP-100",
        premise_code="PREM-100",
        account_number="ACCT-100",
        commodity_type=CommodityType.ELECTRIC,
        voltage_level="240V",
    ).unwrap()
    orphan_sp = ServicePoint.create(
        service_point_code="SP-ORPHAN",
        premise_code="PREM-MISSING",
        account_number="ACCT-MISSING",
    ).unwrap()
    meter = MeterAsset(
        id="ig_mtr_exp_1",
        meter_serial="LG-100001",
        service_point_code="SP-100",
        manufacturer="Landis+Gyr",
        model_code="E650-S4x",
        iana_timezone="America/Chicago",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        effective_from_utc=now,
    )
    hes_binding = MeterHesBinding.create(
        meter_serial="LG-100001",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-west-01",
        hes_device_id="dev-100001",
    ).unwrap()
    topology = GridTopology.create(
        service_point_code="SP-100",
        substation_id="SUB-01",
        feeder_id="FDR-10",
        transformer_id="TX-10",
        phase_configuration=PhaseConfiguration.A,
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id="CIS-SO-EXP-1",
        service_point_id="SP-100",
        order_type=ServiceOrderType.REMOTE_CONNECT,
        status=ServiceOrderStatus.DISPATCHED,
        requested_at_utc=now,
        meter_serial="LG-100001",
        correlation_id="corr-so-exp-1",
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id="SAP-WO-EXP-1",
        service_point_id="SP-100",
        work_type="METER_INSPECTION",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.URGENT,
        created_at_utc=now,
        meter_serial="LG-100001",
        correlation_id="corr-wo-exp-1",
    ).unwrap()
    batch = (
        BatchManifest.received(
            batch_id="ig_bat_exp_1",
            hes_vendor="landis_gyr",
            hes_endpoint_key="lg-west-01",
            bronze_uri="bronze/landis_gyr/ig_bat_exp_1.csv",
            bronze_sha256="a" * 64,
            bronze_bytes=120,
            raw_row_count=1,
            received_at_utc=now,
            correlation_id="corr-bat-exp-1",
        )
        .unwrap()
        .mark_processing()
        .unwrap()
        .mark_normalized(
            silver_uri="silver/landis_gyr/ig_bat_exp_1.parquet",
            quarantine_uri=None,
            valid_row_count=1,
            quarantined_row_count=0,
            duplicate_row_count=0,
            normalized_at_utc=now,
        )
        .unwrap()
    )
    failed_dlv = DeliveryLedgerEntry(
        id="ig_dlv_exp_fail",
        idempotency_key="sap:so:CIS-SO-EXP-1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id=so.id,
        status=DeliveryStatus.FAILED,
        attempt_count=2,
        payload_sha256="b" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        correlation_id="corr-so-exp-1",
        http_status_code=503,
        error_code="HTTP_503",
        error_detail="SAP maintenance window",
    )
    meter_event = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="HES-OUT-EXP-1",
            meter_serial="LG-100001",
            hes_vendor="landis_gyr",
            detected_at_utc=now,
            event_category=MeterEventCategory.OUTAGE,
            event_type_code="3.26.0.85",
            severity=MeterEventSeverity.FEEDER,
            service_point_id="SP-100",
            transformer_id="TX-100",
            feeder_id="FDR-10",
            details_json={"voltage_v": 0.0, "phases": ["A", "B"], "meta": {"code": "3.26.0.85"}},
        )
    ).unwrap()
    oms_dlv = DeliveryLedgerEntry(
        id="ig_dlv_exp_oms",
        idempotency_key="oms:rt:feeder:FDR-10:abc",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-10",
        status=DeliveryStatus.DELIVERED,
        attempt_count=2,
        payload_sha256="c" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="batch-out-1",
        http_status_code=202,
        external_ack_id="oms-ack-000001",
        request_payload_json={
            "clusterRefId": "FDR-10",
            "correlationId": "batch-out-1",
            "count": 1,
            "outages": [
                {
                    "outageId": meter_event.id,
                    "externalOutageId": meter_event.external_event_id,
                    "meterSerial": meter_event.meter_serial,
                    "feederId": "FDR-10",
                }
            ],
        },
        response_payload_json={"ackId": "oms-ack-000001", "accepted": 1},
    )
    unrelated_feeder_dlv = DeliveryLedgerEntry(
        id="ig_dlv_exp_oms_other",
        idempotency_key="oms:rt:feeder:FDR-10:other",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-10",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="d" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
        correlation_id="batch-out-other",
        http_status_code=202,
        external_ack_id="oms-ack-999999",
        request_payload_json={
            "clusterRefId": "FDR-10",
            "correlationId": "batch-out-other",
            "count": 1,
            "outages": [
                {
                    "outageId": "ig_mev_unrelated",
                    "externalOutageId": "HES-OUT-UNRELATED",
                    "meterSerial": "LG-999999",
                }
            ],
        },
        response_payload_json={"ackId": "oms-ack-999999", "accepted": 1},
    )
    event_raw_event = RawEventAudit.received(
        source_system="landis_gyr",
        event_type="stream:energy.outages.realtime",
        external_dedup_key="batch-out-1",
        payload_sha256="e" * 64,
        payload_bytes=256,
        received_at_utc=now,
        correlation_id="batch-out-1",
        http_status_code=200,
        request_payload_json={
            "batchId": "batch-out-1",
            "events": [
                {
                    "externalEventId": meter_event.external_event_id,
                    "meterSerial": meter_event.meter_serial,
                }
            ],
        },
        response_payload_json={"processedCount": 1, "status": "NORMALIZED"},
    ).unwrap()
    storage = FakeObjectStorage(
        {
            "silver/landis_gyr/ig_bat_exp_1.parquet": silver_parquet_bytes(),
            "bronze/landis_gyr/ig_bat_exp_1.csv": b"LG-100001,12.5,kWh\n",
        }
    )
    store = InMemoryOpsStore(
        consumers=(consumer,),
        premises=(premise,),
        service_points=(service_point, orphan_sp),
        meters=(meter,),
        hes_bindings=(hes_binding,),
        grid_topology=(topology,),
        service_orders=(so,),
        work_orders=(wo,),
        meter_events=(meter_event,),
        batches=(batch,),
        deliveries=(failed_dlv, oms_dlv, unrelated_feeder_dlv),
        raw_events=(event_raw_event,),
    )
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        ops_store=store,
        object_storage=storage,
        silver_query=ParquetSilverQueryAdapter(object_storage=storage),
    )
    app = create_app(
        runtime=runtime,
        plugin_extensions=ApiPluginRuntimeExtensions(
            delivery_workflow_id_resolver=EnergyDeliveryWorkflowIdResolver(),
        ),
    )
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    return harness, store, client
