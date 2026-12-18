"""Round-trip integration tests for Oracle MDM, SAP IS-U CIS/OData, Itron EE, and OMS simulators."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path

import pytest

from delivery_ledger.executor import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    HesVendor,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderStatus,
)
from energy.workflows.gateways.enterprise import (
    OmsHttpPublisher,
    OracleMdmEgressAdapter,
    SapIsuErpConnector,
)
from energy.workflows.gateways.ports.outbound import BatchDeliveryMetadata
from seedwork import JsonDict
from simulators.cis.sap_isu import create_sap_isu_simulator_app
from simulators.common import AsgiHttpClientAdapter, ChaosPolicy, FaultMode
from simulators.mdm.itron_ee import create_itron_ee_mdm_simulator_app
from simulators.mdm.oracle import create_oracle_mdm_simulator_app
from simulators.oms.core import create_oms_core_simulator_app
from simulators.outage_burst_bench import (
    InMemoryDeliveryLedgerStore,
    InMemoryGlobalEntityMapStore,
)
from storage.adapters.filesystem import FileSystemObjectStorage
from storage.claim_check import ClaimCheckRouter


@pytest.mark.integration
async def test_oracle_mdm_sap_isu_isolated_apps_prevent_chaos_idempotency_bleed(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "iso_store")
    mdm_app, mdm_state = create_oracle_mdm_simulator_app(
        chaos_policy=ChaosPolicy(
            retry_after_seconds=45,
            scripted_sequence=(FaultMode.RATE_LIMIT_429, FaultMode.ALLOW),
        ),
        claim_storage=storage,
    )
    sap_app, _sap_state = create_sap_isu_simulator_app()

    async with (
        AsgiHttpClientAdapter(mdm_app) as mdm_http,
        AsgiHttpClientAdapter(sap_app) as sap_http,
    ):
        adapter = OracleMdmEgressAdapter(
            endpoint_url="http://simulator.local/mdm/v1/batches",
            http_client=mdm_http,
            claim_check_router=ClaimCheckRouter(storage=storage, threshold_bytes=128),
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )

        # SAP succeeds immediately even while MDM has a scripted 429 pending on the same key
        sap_check = (
            await sap_http.request(
                "POST",
                "http://simulator.local/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders",
                headers={"Idempotency-Key": "shared-key-001"},
                json_body={"OrderType": "MOVE_IN"},
            )
        ).unwrap()
        assert sap_check.status_code == 201

        small_payload = b'{"readings":[1,2,3]}'
        small_meta = BatchDeliveryMetadata(
            batch_id="bat_mdm_small",
            correlation_id="corr_mdm_1",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            record_count=3,
            payload_sha256=hashlib.sha256(small_payload).hexdigest(),
        )
        r1 = await adapter.deliver_silver_batch(
            payload_bytes=small_payload,
            idempotency_key="shared-key-001",
            metadata=small_meta,
        )
        assert r1.is_err
        assert r1.unwrap_err().retry_after_seconds == 45.0

        r2 = await adapter.deliver_silver_batch(
            payload_bytes=small_payload,
            idempotency_key="shared-key-001",
            metadata=small_meta,
        )
        assert r2.is_ok
        assert r2.unwrap().external_ack_id == "mdm-ack-000001"
        assert mdm_state.mdm_batches[0].delivery_mode == "INLINE"

        r3 = await adapter.deliver_silver_batch(
            payload_bytes=small_payload,
            idempotency_key="shared-key-001",
            metadata=small_meta,
        )
        assert r3.is_ok and r3.unwrap().was_idempotent_replay is True
        assert len(mdm_state.mdm_batches) == 1
        assert mdm_state.duplicate_delivery_attempts == 0


@pytest.mark.integration
async def test_oracle_mdm_verifies_claim_check_zstd_sha256_blocks_traversal(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "claim_store")
    app, state = create_oracle_mdm_simulator_app(claim_storage=storage)
    async with AsgiHttpClientAdapter(app) as http_client:
        adapter = OracleMdmEgressAdapter(
            endpoint_url="http://simulator.local/mdm/v1/batches",
            http_client=http_client,
            claim_check_router=ClaimCheckRouter(storage=storage, threshold_bytes=128),
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        large_payload = b'{"readings":[' + b",".join(str(i).encode() for i in range(100)) + b"]}"
        large_meta = BatchDeliveryMetadata(
            batch_id="bat_mdm_large",
            correlation_id="corr_mdm_2",
            hes_vendor=HesVendor.ITRON.value,
            record_count=100,
            payload_sha256=hashlib.sha256(large_payload).hexdigest(),
        )
        r_large = await adapter.deliver_silver_batch(
            payload_bytes=large_payload,
            idempotency_key="idem:mdm:large",
            metadata=large_meta,
        )
        assert r_large.is_ok
        assert state.mdm_batches[0].delivery_mode == "OBJECT_STORAGE_CLAIM_CHECK"
        assert state.mdm_batches[0].claim_check_verified is True

        bad_payloads: tuple[JsonDict, ...] = (
            {
                "batchId": "bat_missing",
                "deliveryMode": "OBJECT_STORAGE_CLAIM_CHECK",
                "claimCheckUri": "claim-check/missing/file.json.zst",
                "payloadSha256": "a" * 64,
                "recordCount": 1,
            },
            {
                "batchId": "bat_trav",
                "deliveryMode": "OBJECT_STORAGE_CLAIM_CHECK",
                "claimCheckUri": "../../etc/passwd",
                "payloadSha256": "a" * 64,
                "recordCount": 1,
            },
            {
                "batchId": "bat_nosha",
                "deliveryMode": "OBJECT_STORAGE_CLAIM_CHECK",
                "claimCheckUri": "claim-check/ok/file.json.zst",
                "recordCount": 1,
            },
            {
                "batchId": "bat_badmode",
                "deliveryMode": "UNKNOWN_MODE",
                "recordCount": 1,
            },
        )
        for payload in bad_payloads:
            bad_resp = (
                await http_client.request(
                    "POST",
                    "http://simulator.local/mdm/v1/batches",
                    json_body=payload,
                )
            ).unwrap()
            assert bad_resp.status_code == 400


@pytest.mark.integration
async def test_itron_ee_mdm_soap_simulator_enforces_idempotency() -> None:
    app, state = create_itron_ee_mdm_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        first = (
            await http_client.request(
                "POST",
                "http://simulator.local/soap",
                headers={"Idempotency-Key": "itron-ee-001"},
                content=b"<soap/>",
            )
        ).unwrap()
        assert first.status_code == 200
        assert "ITRON-EE-ACK-000001" in first.text
        assert state.soap_receipts.total_count == 1

        dup = (
            await http_client.request(
                "POST",
                "http://simulator.local/soap",
                headers={"Idempotency-Key": "itron-ee-001"},
                content=b"<soap/>",
            )
        ).unwrap()
        assert dup.status_code == 200
        assert "ITRON-EE-ACK-000001" in dup.text
        assert state.duplicate_delivery_attempts == 1


@pytest.mark.integration
async def test_sap_isu_simulator_lifecycle_post_skip_unchanged_patch() -> None:
    app, state = create_sap_isu_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        sap = SapIsuErpConnector(
            base_url="http://simulator.local",
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
            gem_repo=InMemoryGlobalEntityMapStore(),
        )
        now = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
        so = ServiceOrder.create(
            external_order_id="CIS-SO-100",
            order_type=ServiceOrderType.MOVE_IN,
            service_point_id="SP-100",
            meter_serial="MTR-100",
            requested_at_utc=now,
        ).unwrap()

        res1 = await sap.sync_service_order(so, idempotency_key="sap:so:1")
        assert res1.is_ok
        assert res1.unwrap().external_entity_id == "SAP-SO-000001"
        assert state.sap_requests_log[0].method == "POST"

        res2 = await sap.sync_service_order(so, idempotency_key="sap:so:2")
        assert res2.is_ok
        assert res2.unwrap().skipped_unchanged is True
        assert len(state.sap_requests_log) == 1

        so_updated = ServiceOrder.create(
            service_order_id=so.id,
            external_order_id="CIS-SO-100",
            order_type=ServiceOrderType.MOVE_IN,
            service_point_id="SP-100",
            meter_serial="MTR-100",
            status=ServiceOrderStatus.COMPLETED,
            requested_at_utc=now,
            completed_at_utc=now,
        ).unwrap()
        res3 = await sap.sync_service_order(so_updated, idempotency_key="sap:so:3")
        assert res3.is_ok
        assert res3.unwrap().external_entity_id == "SAP-SO-000001"
        assert state.sap_requests_log[1].method == "PATCH"

        wo = WorkOrder.create(
            external_work_order_id="MAX-WO-1",
            work_type="METER_SWAP",
            service_point_id="SP-100",
            meter_serial="MTR-100",
            created_at_utc=now,
        ).unwrap()
        assert (await sap.sync_work_order(wo, idempotency_key="sap:wo:1")).is_ok
        wo2 = WorkOrder.create(
            work_order_id=wo.id,
            external_work_order_id="MAX-WO-1",
            work_type="METER_SWAP",
            service_point_id="SP-100",
            meter_serial="MTR-100",
            status=WorkOrderStatus.COMPLETED,
            created_at_utc=now,
            completed_at_utc=now,
        ).unwrap()
        assert (await sap.sync_work_order(wo2, idempotency_key="sap:wo:2")).is_ok

        asset = MeterAsset.create(
            meter_serial="MTR-100",
            model_code="E650",
            iana_timezone="America/Chicago",
            effective_from_utc=now,
            service_point_code="SP-100",
        ).unwrap()
        assert (await sap.sync_meter_asset(asset, idempotency_key="sap:dev:1")).is_ok
        asset2 = MeterAsset.create(
            asset_id=asset.id,
            meter_serial="MTR-100",
            model_code="E650-REV2",
            iana_timezone="America/Chicago",
            effective_from_utc=now,
            service_point_code="SP-100",
        ).unwrap()
        assert (await sap.sync_meter_asset(asset2, idempotency_key="sap:dev:2")).is_ok


@pytest.mark.integration
async def test_sap_isu_patch_decodes_odata_keys_blocks_crlf_injection() -> None:
    app, state = create_sap_isu_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        first = (
            await http_client.request(
                "PATCH",
                "http://simulator.local/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders('SAP%2F01%20A')",
                headers={"Idempotency-Key": "sap:so:enc"},
                json_body={"Status": "COMPLETED"},
            )
        ).unwrap()
        assert first.status_code == 204
        assert "ServiceOrders:SAP/01 A" in state.sap_entities

        dup = (
            await http_client.request(
                "PATCH",
                "http://simulator.local/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders('SAP%2F01%20A')",
                headers={"Idempotency-Key": "sap:so:enc"},
                json_body={"Status": "COMPLETED"},
            )
        ).unwrap()
        assert dup.status_code == 204
        assert state.duplicate_delivery_attempts == 1

        quoted = (
            await http_client.request(
                "PATCH",
                "http://simulator.local/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders('O''Brien')",
                headers={"Idempotency-Key": "sap:so:quote"},
                json_body={"Status": "OPEN"},
            )
        ).unwrap()
        assert quoted.status_code == 204
        assert "ServiceOrders:O'Brien" in state.sap_entities
        assert "O%27%27Brien" in quoted.headers["odata-entityid"]

        crlf = (
            await http_client.request(
                "PATCH",
                "http://simulator.local/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders('bad%250D%250AX-Injected:1')",
                headers={"Idempotency-Key": "sap:so:crlf"},
                json_body={"Status": "OPEN"},
            )
        ).unwrap()
        assert crlf.status_code == 400


@pytest.mark.integration
async def test_oms_simulator_publishes_outage_cluster_reports_stats() -> None:
    app, state = create_oms_core_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        oms = OmsHttpPublisher(
            endpoint_url="http://simulator.local/oms/v1/outages",
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        now = datetime.now(UTC)
        records = tuple(
            MeterEvent.from_inbound(
                InboundMeterEvent(
                    external_event_id=f"EXT-OMS-{i}",
                    meter_serial=f"MTR-{i}",
                    hes_vendor=HesVendor.LANDIS_GYR.value,
                    event_category=MeterEventCategory.OUTAGE,
                    detected_at_utc=now,
                    severity=MeterEventSeverity.FEEDER,
                    feeder_id="FDR-001",
                )
            ).unwrap()
            for i in range(3)
        )
        res = await oms.publish_outages(
            records,
            idempotency_key="oms:cluster:1",
            cluster_ref_id="FDR-001",
        )
        assert res.is_ok
        assert state.total_oms_outages_received == 3
        assert len(state.oms_batches[0].detection_latencies_ms) == 3

        stats = (await http_client.request("GET", "http://simulator.local/sim/stats")).unwrap()
        assert stats.status_code == 200


@pytest.mark.integration
async def test_oms_simulator_rejects_malformed_outages_payload() -> None:
    app, _state = create_oms_core_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        missing_array = (
            await http_client.request(
                "POST", "http://simulator.local/oms/v1/outages", json_body={"outages": "bad"}
            )
        ).unwrap()
        assert missing_array.status_code == 400

        non_dict_item = (
            await http_client.request(
                "POST", "http://simulator.local/oms/v1/outages", json_body={"outages": [123]}
            )
        ).unwrap()
        assert non_dict_item.status_code == 400
