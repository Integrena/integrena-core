"""Unit and HTTP endpoint tests for Schema-Driven Canonical Data Explorer, PII & Orphans."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import httpx
import pyarrow as pa
import pytest

from api import ApiRuntime, create_app
from api.adapters import ParquetSilverQueryAdapter
from api.application.data_explorer import (
    _mask_address,
    _mask_email,
    _mask_name,
    _mask_phone,
    _to_json_scalar,
    resolve_entity_spec,
    resolve_entity_spec_for_canonical_type,
)
from api.ports import AuthenticatedOperator, DataExplorerEntityKey
from audit import (
    PlatformAuditAction,
    RawEventAudit,
)
from authz import PlatformCapability
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
)
from energy_ami import (
    QuarantineQueryFilter,
    SilverQueryFilter,
)
from energy_ami.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    SILVER_READINGS_SCHEMA,
    table_to_parquet_bytes,
)
from energy_canonical import (
    BatchManifest,
    CanonicalSyncEntityType,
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
from seedwork import DomainError, Result, TransientError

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


def _build_explorer_app() -> tuple[OidcTestHarness, InMemoryOpsStore, httpx.AsyncClient]:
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
            "silver/landis_gyr/ig_bat_exp_1.parquet": _silver_parquet_bytes(),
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
    app = create_app(runtime=runtime)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    return harness, store, client


@pytest.mark.unit
async def test_data_explorer_lists_entity_catalog() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        catalog = await client.get("/api/v1/data/entities", headers=headers)
        assert catalog.status_code == 200
        entity_keys = [e["entity_key"] for e in catalog.json()["entities"]]
        assert entity_keys == [
            "consumers",
            "premises",
            "service_points",
            "meter_assets",
            "meter_hes_bindings",
            "grid_topology",
            "service_orders",
            "work_orders",
            "meter_events",
            "device_commands",
            "interval_readings",
        ]


@pytest.mark.unit
async def test_data_explorer_lists_records_for_all_entities() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        for entity_key, pk_field, expected_val in (
            ("consumers", "account_number", "ACCT-100"),
            ("premises", "premise_code", "PREM-100"),
            ("service_points", "service_point_code", "SP-100"),
            ("meter_assets", "meter_serial", "LG-100001"),
            ("meter_hes_bindings", "meter_serial", "LG-100001"),
            ("grid_topology", "service_point_code", "SP-100"),
            ("service_orders", "external_order_id", "CIS-SO-EXP-1"),
            ("work_orders", "external_work_order_id", "SAP-WO-EXP-1"),
            ("meter_events", "external_event_id", "HES-OUT-EXP-1"),
            ("interval_readings", "meter_serial", "LG-100001"),
        ):
            resp = await client.get(f"/api/v1/data/entities/{entity_key}/records", headers=headers)
            assert resp.status_code == 200
            body = resp.json()
            assert body["entity_key"] == entity_key
            assert body["total_count"] >= 1
            assert any(row[pk_field] == expected_val for row in body["rows"])


@pytest.mark.unit
async def test_data_explorer_masks_pii_without_audit_entry() -> None:
    harness, store, client = _build_explorer_app()
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        masked_list = await client.get(
            "/api/v1/data/entities/consumers/records", headers=viewer_headers
        )
        assert masked_list.status_code == 200
        masked_body = masked_list.json()
        assert masked_body["pii_masked"] is True
        assert masked_body["rows"][0]["full_name"] == "E*** R***"
        assert masked_body["rows"][0]["email"] == "el***@utility.test"
        assert masked_body["rows"][0]["phone"] == "***-***-0199"

        masked_detail = await client.get(
            "/api/v1/data/entities/consumers/records/ACCT-100",
            headers=viewer_headers,
        )
        assert masked_detail.status_code == 200
        assert masked_detail.json()["pii_masked"] is True
        assert masked_detail.json()["data"]["full_name"] == "E*** R***"
        assert len(store.audit_entries) == 0


@pytest.mark.unit
async def test_data_explorer_audits_unmasked_pii_list_access() -> None:
    harness, store, client = _build_explorer_app()
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    async with client:
        unmasked_list = await client.get(
            "/api/v1/data/entities/consumers/records",
            headers=admin_headers,
        )
        assert unmasked_list.status_code == 200
        body = unmasked_list.json()
        assert body["pii_masked"] is False
        assert body["rows"][0]["full_name"] == "Elena Rostova"
        assert body["rows"][0]["email"] == "elena.rostova@utility.test"
        assert len(store.audit_entries) == 1
        assert store.audit_entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value
        assert store.audit_entries[0].resource_type == "data:consumers"
        assert store.audit_entries[0].resource_id == "*list"
        assert store.audit_entries[0].metadata["access_mode"] == "list"


@pytest.mark.unit
async def test_data_explorer_audits_unmasked_pii_detail_access() -> None:
    harness, store, client = _build_explorer_app()
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    async with client:
        unmasked_detail = await client.get(
            "/api/v1/data/entities/consumers/records/ACCT-100",
            headers=admin_headers,
        )
        assert unmasked_detail.status_code == 200
        assert unmasked_detail.json()["pii_masked"] is False
        assert unmasked_detail.json()["data"]["full_name"] == "Elena Rostova"
        assert unmasked_detail.json()["data"]["email"] == "elena.rostova@utility.test"
        assert len(store.audit_entries) == 1
        assert store.audit_entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value
        assert store.audit_entries[0].resource_type == "data:consumers"
        assert store.audit_entries[0].metadata["access_mode"] == "detail"


@pytest.mark.unit
async def test_data_explorer_detail_joins_cim_lineage() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        meter_detail = await client.get(
            "/api/v1/data/entities/meter_assets/records/LG-100001",
            headers=headers,
        )
        assert meter_detail.status_code == 200
        m_body = meter_detail.json()
        assert m_body["lineage"]["service_point_code"] == "SP-100"
        assert m_body["lineage"]["hes_vendor"] == "landis_gyr"
        assert m_body["lineage"]["feeder_id"] == "FDR-10"
        assert m_body["lineage"]["transformer_id"] == "TX-10"

        so_detail = await client.get(
            "/api/v1/data/entities/service_orders/records/CIS-SO-EXP-1",
            headers=headers,
        )
        assert so_detail.status_code == 200
        assert so_detail.json()["lineage"]["deliveries"][0]["status"] == "FAILED"


@pytest.mark.unit
async def test_data_explorer_detail_returns_not_found_for_missing_record() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        missing = await client.get(
            "/api/v1/data/entities/meter_assets/records/DOES-NOT-EXIST",
            headers=headers,
        )
        assert missing.status_code == 404


@pytest.mark.unit
async def test_data_explorer_filters_silver_readings_by_obis_code() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        filtered_miss = await client.get(
            "/api/v1/data/entities/interval_readings/records?obis_code=NO-SUCH-OBIS",
            headers=headers,
        )
        assert filtered_miss.status_code == 200
        assert filtered_miss.json()["total_count"] == 0


@pytest.mark.unit
async def test_data_explorer_reports_orphan_quality_checks() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        orphans = await client.get("/api/v1/data/quality/orphans", headers=headers)
        assert orphans.status_code == 200
        o_body = orphans.json()
        assert o_body["total_orphan_count"] == 2
        checks = {c["check_key"]: c for c in o_body["checks"]}
        assert checks["service_points_missing_premise"]["orphan_count"] == 1
        assert checks["service_points_missing_premise"]["sample_keys"] == ["SP-ORPHAN"]
        assert checks["service_points_missing_consumer"]["orphan_count"] == 1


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


@pytest.mark.unit
async def test_data_explorer_fails_closed_when_pdp_unavailable_on_pii() -> None:
    harness, store, _client = _build_explorer_app()
    base_authz = harness.authz_runtime

    class _PiiUnavailableAuthzRuntime:
        async def authorize_request(
            self,
            *,
            bearer_token: str | None,
            required_capability: PlatformCapability | str,
            resource_type: str,
            resource_id: str | None = None,
            org_unit_id: str | None = None,
            client_ip: str | None = None,
        ) -> Result[AuthenticatedOperator, DomainError]:
            if required_capability == PlatformCapability.PII_VIEWER:
                return Result.fail(
                    TransientError(
                        code="AUTHZ_UNAVAILABLE",
                        message="Simulated Local PDP outage for PII check.",
                        remediation_hint="Retry after PDP recovers.",
                    )
                )
            return await base_authz.authorize_request(
                bearer_token=bearer_token,
                required_capability=required_capability,
                resource_type=resource_type,
                resource_id=resource_id,
                org_unit_id=org_unit_id,
                client_ip=client_ip,
            )

    runtime = ApiRuntime(
        authz_runtime=_PiiUnavailableAuthzRuntime(),
        ops_store=store,
    )
    app = create_app(runtime=runtime)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        resp = await client.get("/api/v1/data/entities/consumers/records", headers=headers)
        assert resp.status_code == 503
        assert resp.json()["detail"]["code"] == "AUTHZ_UNAVAILABLE"


@pytest.mark.unit
def test_data_explorer_spec_resolution_masking_and_scalar_serialization() -> None:
    assert resolve_entity_spec(DataExplorerEntityKey.CONSUMERS) is not None
    assert resolve_entity_spec("CONSUMERS") is not None
    assert resolve_entity_spec("unknown_key") is None

    assert resolve_entity_spec_for_canonical_type(CanonicalSyncEntityType.METER_ASSET) is not None
    assert resolve_entity_spec_for_canonical_type("meter_asset") is not None
    assert resolve_entity_spec_for_canonical_type("nonexistent") is None

    assert _mask_name("   ") == "***"
    assert _mask_email("invalid-email") == "***"
    assert _mask_email("a@example.com") == "a***@example.com"
    assert _mask_phone("12") == "***-***-***"
    assert _mask_address("Main") == "***"
    assert _mask_address("100 Oak Ave") == "*** Oak Ave"

    assert _to_json_scalar(date(2026, 6, 1)) == "2026-06-01"
    assert _to_json_scalar(datetime(2026, 6, 1, 12, 0)) == "2026-06-01T12:00:00+00:00"
    assert _to_json_scalar(datetime(2026, 6, 1, 12, 0, tzinfo=UTC)) == "2026-06-01T12:00:00+00:00"
    assert _to_json_scalar(Decimal("42.5")) == 42.5
    fallback = _to_json_scalar(object())
    assert isinstance(fallback, str) and fallback.startswith("<object")


@pytest.mark.unit
async def test_data_explorer_meter_event_record_detail_links_topology_oms_delivery() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        resp = await client.get(
            "/api/v1/data/entities/meter_events/records/HES-OUT-EXP-1",
            headers=headers,
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["entity_key"] == "meter_events"
        assert body["data"]["external_event_id"] == "HES-OUT-EXP-1"
        assert body["data"]["event_category"] == "OUTAGE"
        assert body["data"]["details_json"] == {
            "voltage_v": 0.0,
            "phases": ["A", "B"],
            "meta": {"code": "3.26.0.85"},
        }
        assert body["lineage"]["meter_serial"] == "LG-100001"
        assert body["lineage"]["feeder_id"] == "FDR-10"
        assert body["lineage"]["service_point_code"] == "SP-100"
        assert len(body["lineage"]["deliveries"]) == 1
        assert body["lineage"]["deliveries"][0]["id"] == "ig_dlv_exp_oms"
        assert body["lineage"]["deliveries"][0]["target_system"] == "oms"
        assert body["lineage"]["deliveries"][0]["external_ack_id"] == "oms-ack-000001"
        assert body["lineage"]["deliveries"][0]["attempt_count"] == 2
        assert body["lineage"]["deliveries"][0]["request_payload_json"]["clusterRefId"] == "FDR-10"
        assert (
            body["lineage"]["deliveries"][0]["response_payload_json"]["ackId"] == "oms-ack-000001"
        )
        assert body["lineage"]["raw_event"]["correlation_id"] == "batch-out-1"
        assert body["lineage"]["raw_event"]["request_payload_json"]["batchId"] == "batch-out-1"
        assert body["lineage"]["workflow_id"] == "stream-outage_telemetry-batch-out-1"


@pytest.mark.unit
async def test_delivery_detail_endpoint_returns_payloads_and_404() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        ok = await client.get("/api/v1/deliveries/ig_dlv_exp_oms", headers=headers)
        assert ok.status_code == 200
        body = ok.json()
        assert body["id"] == "ig_dlv_exp_oms"
        assert body["workflow_id"] == "stream-outage_telemetry-batch-out-1"
        assert body["request_payload_json"]["clusterRefId"] == "FDR-10"
        assert body["response_payload_json"]["ackId"] == "oms-ack-000001"

        missing = await client.get("/api/v1/deliveries/ig_dlv_missing", headers=headers)
        assert missing.status_code == 404


@pytest.mark.unit
async def test_data_explorer_meter_events_filters_by_category_severity() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        matched = await client.get(
            "/api/v1/data/entities/meter_events/records?event_category=OUTAGE&severity=FEEDER",
            headers=headers,
        )
        assert matched.status_code == 200
        body = matched.json()
        assert body["total_count"] == 1
        assert body["rows"][0]["details_json"] == {
            "voltage_v": 0.0,
            "phases": ["A", "B"],
            "meta": {"code": "3.26.0.85"},
        }

        unmatched = await client.get(
            "/api/v1/data/entities/meter_events/records?event_category=TAMPER",
            headers=headers,
        )
        assert unmatched.status_code == 200
        assert unmatched.json()["total_count"] == 0


@pytest.mark.unit
async def test_data_explorer_meter_events_rejects_invalid_enum_filters() -> None:
    harness, _store, client = _build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        invalid_cat = await client.get(
            "/api/v1/data/entities/meter_events/records?event_category=INVALID",
            headers=headers,
        )
        assert invalid_cat.status_code == 422

        invalid_sev = await client.get(
            "/api/v1/data/entities/meter_events/records?severity=BOGUS",
            headers=headers,
        )
        assert invalid_sev.status_code == 422
