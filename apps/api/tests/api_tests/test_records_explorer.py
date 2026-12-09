"""Unit and HTTP endpoint tests for Phase 7B Customer Support Data Explorer & Silver Query Adapter."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pyarrow as pa
import pytest

from ami import QuarantineQueryFilter, SilverQueryFilter
from ami.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    SILVER_READINGS_SCHEMA,
    table_to_parquet_bytes,
)
from api import ApiRuntime, create_app
from api.adapters import ParquetSilverQueryAdapter
from canonical import (
    BatchManifest,
    DeliveryLedgerEntry,
    DeliverySourceRefType,
    DeliveryStatus,
    DeliveryTransport,
    HesVendor,
    MeterAsset,
    MeterStatus,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)

from ._fakes import FakeObjectStorage, InMemoryOpsStore, OidcTestHarness


def _silver_parquet_bytes() -> bytes:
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


def _build_explorer_app() -> tuple[OidcTestHarness, httpx.AsyncClient]:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    harness = OidcTestHarness()
    meter = MeterAsset(
        id="ig_mtr_exp_1",
        meter_serial="LG-100001",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg-west-01",
        hes_device_id="dev-100001",
        service_point_id="SP-100",
        feeder_id="FDR-10",
        transformer_id="TX-10",
        iana_timezone="America/Chicago",
        status=MeterStatus.ACTIVE,
        effective_from_utc=now,
    )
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
    storage = FakeObjectStorage(
        {
            "silver/landis_gyr/ig_bat_exp_1.parquet": _silver_parquet_bytes(),
            "bronze/landis_gyr/ig_bat_exp_1.csv": b"LG-100001,12.5,kWh\n",
        }
    )
    store = InMemoryOpsStore(
        meters=(meter,),
        service_orders=(so,),
        work_orders=(wo,),
        batches=(batch,),
        deliveries=(failed_dlv,),
    )
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        ops_store=store,
        object_storage=storage,
        silver_query=ParquetSilverQueryAdapter(object_storage=storage),
    )
    app = create_app(runtime=runtime)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    return harness, client


@pytest.mark.unit
async def test_records_explorer_lists_all_four_entity_tabs() -> None:
    harness, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        for entity_type, expected_key in (
            ("meter_asset", "LG-100001"),
            ("service_order", "CIS-SO-EXP-1"),
            ("work_order", "SAP-WO-EXP-1"),
            ("silver_interval", "LG-100001"),
        ):
            resp = await client.get(f"/api/v1/records?entity_type={entity_type}", headers=headers)
            assert resp.status_code == 200
            body = resp.json()
            assert body["entity_type"] == entity_type
            assert body["total_count"] == 1
            assert body["items"][0]["primary_key"] == expected_key


@pytest.mark.unit
async def test_record_detail_returns_four_stage_pipeline_with_failed_egress_replay() -> None:
    harness, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        resp = await client.get("/api/v1/records/service_order/CIS-SO-EXP-1", headers=headers)
        assert resp.status_code == 200
        body = resp.json()
        assert body["display_title"] == "Service Order CIS-SO-EXP-1"
        assert len(body["stages"]) == 4
        assert body["stages"][0]["status"] == "SUCCEEDED"
        assert body["stages"][3]["status"] == "FAILED"
        assert body["stages"][3]["replayable"] is True
        assert body["stages"][3]["replay_target_id"] == "ig_dlv_exp_fail"
        assert body["stages"][3]["replay_stage"] == "STAGE_3_SILVER_EGRESS"

        missing = await client.get("/api/v1/records/meter_asset/DOES-NOT-EXIST", headers=headers)
        assert missing.status_code == 404

        meter_detail = await client.get("/api/v1/records/meter_asset/LG-100001", headers=headers)
        assert meter_detail.status_code == 200
        assert len(meter_detail.json()["stages"]) == 4

        wo_detail = await client.get("/api/v1/records/work_order/SAP-WO-EXP-1", headers=headers)
        assert wo_detail.status_code == 200
        assert len(wo_detail.json()["stages"]) == 4

        silver_list = await client.get(
            "/api/v1/records?entity_type=silver_interval&q=LG-100001&obis_code=1-0:1.8.0",
            headers=headers,
        )
        assert silver_list.status_code == 200
        silver_id = silver_list.json()["items"][0]["record_id"]

        silver_detail = await client.get(
            f"/api/v1/records/silver_interval/{silver_id}", headers=headers
        )
        assert silver_detail.status_code == 200
        assert len(silver_detail.json()["stages"]) == 4

        filtered_miss = await client.get(
            "/api/v1/records?entity_type=silver_interval&obis_code=NO-SUCH-OBIS",
            headers=headers,
        )
        assert filtered_miss.status_code == 200
        assert filtered_miss.json()["total_count"] == 0


@pytest.mark.unit
async def test_parquet_silver_query_adapter_reads_silver_quarantine_snippets() -> None:
    now = datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    quarantine_table = pa.table(
        {
            "batch_id": ["ig_bat_exp_1"],
            "original_batch_id": ["ig_bat_exp_1"],
            "hes_vendor": ["landis_gyr"],
            "hes_endpoint_key": ["lg-north-hes"],
            "bronze_uri": ["bronze/landis_gyr/raw.csv"],
            "row_index": [0],
            "meter_serial": ["LG-100001"],
            "service_point_id": ["SP-100001"],
            "profile_type": ["LOAD_PROFILE"],
            "obis_code": ["1-0:1.8.0"],
            "raw_captured_at": ["2026-06-01T00:15:00Z"],
            "raw_measured_at": ["2026-06-01T00:15:00Z"],
            "interval_minutes": [15],
            "raw_value": ["-5.0"],
            "unit": ["kWh"],
            "revision": [1],
            "status_word": [0],
            "reading_reason": [1],
            "data_source": [1],
            "voltage_v": [240.0],
            "vendor_quality_flag": ["VALID"],
            "reason_code": ["NEGATIVE_CONSUMPTION_VALUE"],
            "reason_detail": ["Negative consumption"],
            "remediation_hint": ["Inspect negative reading"],
            "raw_byte_offset": [0],
            "raw_byte_length": [40],
            "quarantined_at_utc": [now],
        },
        schema=QUARANTINE_READINGS_SCHEMA,
    )
    storage = FakeObjectStorage(
        {
            "silver/landis_gyr/good.parquet": _silver_parquet_bytes(),
            "quarantine/landis_gyr/good.parquet": table_to_parquet_bytes(quarantine_table),
            "bronze/landis_gyr/raw.csv": b"LG-100001,12.5,kWh\n",
        }
    )
    adapter = ParquetSilverQueryAdapter(object_storage=storage)

    page = await adapter.query_silver(
        ("silver/landis_gyr/good.parquet", "silver/landis_gyr/missing.parquet"),
        SilverQueryFilter(
            meter_serial="LG-100001",
            obis_code="1-0:1.8.0",
            source_batch_id="ig_bat_exp_1",
            limit=10,
            offset=0,
        ),
    )
    assert page.is_ok
    assert page.unwrap().num_rows == 1

    q_page = await adapter.query_quarantine(
        ("quarantine/landis_gyr/good.parquet", "quarantine/landis_gyr/missing.parquet"),
        QuarantineQueryFilter(
            meter_serial="LG-100001",
            reason_code="NEGATIVE_CONSUMPTION_VALUE",
            limit=10,
            offset=0,
        ),
    )
    assert q_page.is_ok
    assert q_page.unwrap().num_rows == 1

    snippet = await adapter.fetch_raw_bronze_snippet(
        bronze_uri="bronze/landis_gyr/raw.csv",
        raw_byte_offset=0,
        raw_byte_length=18,
    )
    assert snippet.is_ok
    assert "LG-100001" in snippet.unwrap()


@pytest.mark.unit
async def test_parquet_silver_query_adapter_handles_corrupt_or_empty_parquet() -> None:
    storage = FakeObjectStorage(
        {
            "silver/landis_gyr/corrupt.parquet": b"not-parquet-bytes",
            "quarantine/landis_gyr/corrupt.parquet": b"not-parquet-bytes",
        }
    )
    adapter = ParquetSilverQueryAdapter(object_storage=storage)

    bad = await adapter.query_silver(("silver/landis_gyr/corrupt.parquet",), SilverQueryFilter())
    assert bad.is_err

    bad_q = await adapter.query_quarantine(
        ("quarantine/landis_gyr/corrupt.parquet",), QuarantineQueryFilter()
    )
    assert bad_q.is_err

    empty_page = await adapter.query_silver((), SilverQueryFilter())
    assert empty_page.is_ok
    assert empty_page.unwrap().num_rows == 0

    empty_q = await adapter.query_quarantine((), QuarantineQueryFilter())
    assert empty_q.is_ok
    assert empty_q.unwrap().num_rows == 0
