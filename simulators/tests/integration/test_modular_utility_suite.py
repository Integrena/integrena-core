"""Integration tests for the 10-component Modular Utility Simulator Suite & Control Plane."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from delivery_ledger.executor import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    HesVendor,
    MeterAsset,
    MeterLifecycleStatus,
)
from energy.workflows.activities import OutageBatchActivities
from energy.workflows.contracts import UtilityTopic
from energy.workflows.gateways.enterprise import (
    ItronEeMdmEgressAdapter,
    OmsHttpPublisher,
)
from energy.workflows.gateways.ports.outbound import BatchDeliveryMetadata
from http_client.soap import SoapMtlsClient
from pubsub import InMemoryEventBus, InMemoryMessagePublisher
from security import HmacSha256Verifier
from simulators.common import (
    AsgiHttpClientAdapter,
    ChaosPolicy,
    ComponentModeUpdate,
    FaultMode,
    FleetScale,
    HealthProfile,
    LoadProfile,
)
from simulators.control import (
    AsgiWebhookTransportAdapter,
    InMemoryExtractionTrigger,
    InMemoryOutageBusPublisher,
    InMemoryWebhookTransport,
    PubSubOutageBusPublisherAdapter,
    SimulatorEmitterSupervisor,
    build_default_utility_suite,
)
from simulators.control.cli import main as sim_ctl_main
from simulators.dev_server import create_local_simulators_app
from simulators.hes.siemens import create_siemens_simulator_app
from simulators.hes.zonos import create_zonos_simulator_app
from simulators.mdm.itron_ee import create_itron_ee_mdm_simulator_app
from simulators.outage_burst_bench import (
    InMemoryDeliveryLedgerStore,
    InMemoryMeterAssetStore,
    InMemoryMeterEventStore,
)
from storage.adapters.filesystem import FileSystemObjectStorage
from storage.adapters.obstore_adapter import ObstoreObjectStorage
from storage.claim_check import ClaimCheckRouter
from temporal import StreamBatchMessageDto


@pytest.mark.integration
def test_component_fault_isolation_keeps_healthy_gis_serving_when_cis_is_faulted() -> None:
    app = create_local_simulators_app(scale=FleetScale.MINI)
    client = TestClient(app)

    patch_resp = client.patch(
        "/sim/components/cis_sap_isu",
        json={"load_profile": "NORMAL", "health_profile": "FAULTED"},
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["health_profile"] == "FAULTED"

    cis_resp = client.get("/cis/sap-isu/discovery/entities")
    assert cis_resp.status_code == 503

    gis_resp = client.get("/gis/esri/discovery/entities")
    assert gis_resp.status_code == 200
    assert [e["name"] for e in gis_resp.json()["entities"]] == ["GridTopology"]


@pytest.mark.integration
def test_cis_degraded_oauth_rotation_cursor_sync_signed_hmac_webhook() -> None:
    webhooks = InMemoryWebhookTransport()
    app = create_local_simulators_app(
        scale=FleetScale.MINI,
        webhook_transport=webhooks,
        require_cis_auth=True,
    )
    client = TestClient(app)

    secret = "sim-cis-hmac-secret-test"
    cfg = client.patch(
        "/sim/components/cis_sap_isu",
        json={
            "load_profile": "PEAK",
            "health_profile": "DEGRADED",
            "auth_expire_every_n": 2,
            "page_size": 4,
            "batch_size": 3,
            "target_webhook_url": "http://api.local/api/v1/ingress/sap-isu",
            "webhook_secret": secret,
        },
    )
    assert cfg.status_code == 200

    # Unauthenticated call fails 401
    unauth = client.get("/cis/sap-isu/discovery/entities/ServiceOrders")
    assert unauth.status_code == 401

    # Force clean deterministic chaos policy on CIS while keeping custom page_size/batch_size/auth_expire
    registry = app.state.simulator_registry
    registry.configure_component(
        "cis_sap_isu",
        ComponentModeUpdate(
            chaos_policy=ChaosPolicy(seed=1),
        ),
    ).unwrap()
    tok_resp2 = client.post("/cis/sap-isu/oauth/token")
    assert tok_resp2.status_code == 200
    token = tok_resp2.json()["access_token"]

    # Call 1 succeeds with Bearer token; Call 2 triggers deterministic 401 expiry
    p1 = client.get(
        "/cis/sap-isu/discovery/entities/ServiceOrders",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert p1.status_code == 200
    assert p1.json()["has_more"] is True

    p2_expired = client.get(
        "/cis/sap-isu/discovery/entities/ServiceOrders",
        params={"cursor": p1.json()["next_cursor"]},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert p2_expired.status_code == 401
    assert p2_expired.json()["error"] == "TOKEN_EXPIRED"

    # Refresh token and complete second page cleanly
    refreshed = client.post("/cis/sap-isu/oauth/token").json()["access_token"]
    p2_ok = client.get(
        "/cis/sap-isu/discovery/entities/ServiceOrders",
        params={"cursor": p1.json()["next_cursor"]},
        headers={"Authorization": f"Bearer {refreshed}"},
    )
    assert p2_ok.status_code == 200
    assert len(p2_ok.json()["records"]) >= 4

    # Trigger deterministic CIS tick and verify HMAC-SHA256 signature with platform verifier
    tick_resp = client.post("/sim/components/cis_sap_isu/tick")
    assert tick_resp.status_code == 200
    assert tick_resp.json()["webhook_deliveries"] == 1
    assert len(webhooks.deliveries) == 1

    delivered = webhooks.deliveries[0]
    verifier = HmacSha256Verifier()
    ts_unix = int(delivered.headers["X-Integrena-Timestamp"])
    verify_res = verifier.verify(
        secret=secret.encode("utf-8"),
        payload=delivered.body_bytes,
        timestamp_unix=ts_unix,
        provided_signature=delivered.headers["X-Integrena-Signature"],
    )
    assert verify_res.is_ok
    parsed_body = json.loads(delivered.body_bytes.decode("utf-8"))
    assert len(parsed_body["records"]) == 3


@pytest.mark.integration
async def test_hes_critical_outage_burst_recovers_against_degraded_oms_zero_duplicates(
    tmp_path: Path,
) -> None:
    bronze_store = FileSystemObjectStorage(tmp_path / "bronze_store")
    outage_bus = InMemoryOutageBusPublisher()
    suite = build_default_utility_suite(
        scale=FleetScale.MINI,
        bronze_storage=bronze_store,
        outage_publisher=outage_bus,
    )

    # Configure hes_landis_gyr to CRITICAL + HEALTHY and oms_core to scripted 503 recovery
    suite.configure_component(
        "hes_landis_gyr",
        ComponentModeUpdate(
            load_profile=LoadProfile.CRITICAL,
            health_profile=HealthProfile.HEALTHY,
            batch_size=5,
        ),
    ).unwrap()
    suite.configure_component(
        "oms_core",
        ComponentModeUpdate(
            load_profile=LoadProfile.NORMAL,
            health_profile=HealthProfile.DEGRADED,
            chaos_policy=ChaosPolicy(
                retry_after_seconds=1,
                scripted_sequence=(FaultMode.UNAVAILABLE_503, FaultMode.ALLOW),
            ),
        ),
    ).unwrap()

    now = datetime.now(UTC)
    tick = (await suite.tick_component("hes_landis_gyr", now_utc=now)).unwrap()
    assert len(tick.bronze_uris) == 1
    assert outage_bus.total_events == 5
    topic, payloads, _corr = outage_bus.published_batches[0]
    assert topic == UtilityTopic.OUTAGES_REALTIME.value

    # Feed emitted outage payloads through real OutageBatchActivities into oms_core
    oms_entry = suite.get("oms_core").unwrap()
    meter_event_repo = InMemoryMeterEventStore()
    meter_assets = tuple(
        MeterAsset.create(
            meter_serial=str(item["meter_serial"]),
            iana_timezone="America/Chicago",
            effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
            service_point_code=str(item["service_point_id"]),
            lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        ).unwrap()
        for item in payloads
    )
    meter_repo = InMemoryMeterAssetStore(meter_assets)
    ledger_repo = InMemoryDeliveryLedgerStore()

    async with AsgiHttpClientAdapter(oms_entry.app) as oms_http:
        oms_pub = OmsHttpPublisher(
            endpoint_url="http://simulator.local/oms/v1/outages",
            http_client=oms_http,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=ledger_repo),
        )
        acts = OutageBatchActivities(
            meter_asset_repo=meter_repo,
            meter_event_repo=meter_event_repo,
            oms_publisher=oms_pub,
        )
        batch_messages = [
            StreamBatchMessageDto.from_raw(
                topic=topic,
                ack_token=f"0:{idx}",
                message_id=str(p["external_outage_id"]),
                payload_bytes=json.dumps(p).encode("utf-8"),
                key=str(p["meter_serial"]),
                partition=0,
                offset=idx,
            )
            for idx, p in enumerate(payloads)
        ]

        # First attempt hits scripted 503 on OMS and returns nack_batch=True
        first_outcome = await acts.process_batch_messages(batch_messages)
        assert first_outcome.nack_batch is True
        unbalanced = suite.reconcile()
        assert unbalanced.outages_emitted == 5
        assert unbalanced.oms_outages_received == 0
        assert unbalanced.healthy_reconciliation is False

        # Retry succeeds against OMS with zero duplicate deliveries
        second_outcome = await acts.process_batch_messages(batch_messages)
        assert second_outcome.nack_batch is False
        assert second_outcome.processed_count == 5

    reconcile = suite.reconcile()
    assert reconcile.zero_duplicates_verified is True
    assert reconcile.healthy_reconciliation is True
    assert reconcile.outages_emitted == 5
    assert reconcile.oms_outages_received == 5
    assert reconcile.bronze_drops_total == 1
    oms_snap = next(s for s in reconcile.components if s.component_id == "oms_core")
    assert oms_snap.received_total == 5
    assert oms_snap.duplicate_attempts == 0
    assert oms_snap.fault_counts["UNAVAILABLE_503"] == 1


@pytest.mark.integration
async def test_supervisor_triggers_active_mdm_oracle_skips_paused_components() -> None:
    trigger = InMemoryExtractionTrigger()
    suite = build_default_utility_suite(
        scale=FleetScale.MINI,
        extraction_trigger=trigger,
        initial_load=LoadProfile.PAUSED,
    )
    supervisor = SimulatorEmitterSupervisor(suite)

    # All components PAUSED -> supervisor emits 0
    emitted_paused = await supervisor.tick_once(now_utc=datetime.now(UTC))
    assert emitted_paused == 0
    assert len(trigger.requests) == 0

    # Enable mdm_oracle only -> supervisor triggers 1 extraction job
    suite.configure_component(
        "mdm_oracle",
        ComponentModeUpdate(load_profile=LoadProfile.NORMAL, batch_size=6),
    ).unwrap()
    emitted_active = await supervisor.tick_once(now_utc=datetime.now(UTC))
    assert emitted_active == 1
    assert len(trigger.requests) == 1
    assert len(trigger.requests[0].meter_serials) == 6


@pytest.mark.integration
def test_bulk_configure_is_atomic_on_unknown_component_id() -> None:
    app = create_local_simulators_app(scale=FleetScale.MINI)
    client = TestClient(app)

    bad = client.post(
        "/sim/components/bulk-configure",
        json={
            "components": {
                "hes_landis_gyr": {"load_profile": "CRITICAL"},
                "does_not_exist": {"load_profile": "PEAK"},
            }
        },
    )
    assert bad.status_code == 404

    # hes_landis_gyr must remain untouched (NORMAL) because bulk-configure is atomic
    comps = {c["component_id"]: c for c in client.get("/sim/components").json()["components"]}
    assert comps["hes_landis_gyr"]["load_profile"] == "NORMAL"

    good = client.post(
        "/sim/components/bulk-configure",
        json={
            "components": {
                "hes_landis_gyr": {"preset": "CRITICAL"},
                "oms_core": {"preset": "DEGRADED"},
            }
        },
    )
    assert good.status_code == 200
    comps_after = {c["component_id"]: c for c in client.get("/sim/components").json()["components"]}
    assert comps_after["hes_landis_gyr"]["load_profile"] == "CRITICAL"
    assert comps_after["oms_core"]["health_profile"] == "DEGRADED"


@pytest.mark.integration
def test_control_cli_supports_status_set_tick_reconcile_reset(
    capsys: pytest.CaptureFixture[str],
) -> None:
    app = create_local_simulators_app(scale=FleetScale.MINI)
    # Use TestClient's synchronous ASGI transport directly for zero-socket CLI verification
    client = TestClient(app)
    transport = httpx.MockTransport(
        lambda req: httpx.Response(
            status_code=(
                res := client.request(
                    req.method,
                    str(req.url.raw_path.decode("ascii")),
                    content=req.content,
                    headers=dict(req.headers),
                )
            ).status_code,
            content=res.content,
            headers=dict(res.headers),
        )
    )

    assert sim_ctl_main(["status"], transport=transport) == 0
    status_out = json.loads(capsys.readouterr().out)
    assert len(status_out["components"]) == 10

    assert (
        sim_ctl_main(
            ["set", "hes_itron", "--load", "PEAK", "--health", "DEGRADED"],
            transport=transport,
        )
        == 0
    )
    set_out = json.loads(capsys.readouterr().out)
    assert set_out["load_profile"] == "PEAK"
    assert set_out["health_profile"] == "DEGRADED"

    assert sim_ctl_main(["tick", "gis_esri"], transport=transport) == 0
    tick_out = json.loads(capsys.readouterr().out)
    assert tick_out["component_id"] == "gis_esri"

    assert sim_ctl_main(["reconcile"], transport=transport) == 0
    rec_out = json.loads(capsys.readouterr().out)
    assert rec_out["zero_duplicates_verified"] is True

    assert sim_ctl_main(["reset"], transport=transport) == 0
    reset_out = json.loads(capsys.readouterr().out)
    assert reset_out["status"] == "reset"


@pytest.mark.integration
async def test_eam_gis_signed_webhooks_deliver_over_asgi_transport() -> None:
    received_bodies: list[bytes] = []
    received_headers: list[dict[str, str]] = []
    sink_app = FastAPI()

    @sink_app.post("/webhook")
    async def receive_wh(request: Request) -> JSONResponse:
        received_bodies.append(await request.body())
        received_headers.append(dict(request.headers))
        return JSONResponse(status_code=202, content={"ok": True})

    async with AsgiHttpClientAdapter(sink_app) as asgi_client:
        transport = AsgiWebhookTransportAdapter(asgi_client)
        suite = build_default_utility_suite(
            scale=FleetScale.MINI,
            webhook_transport=transport,
        )
        secret = "eam-gis-shared-secret"
        for comp_id in ("eam_maximo", "gis_esri"):
            suite.configure_component(
                comp_id,
                ComponentModeUpdate(
                    load_profile=LoadProfile.PEAK,
                    health_profile=HealthProfile.HEALTHY,
                    batch_size=2,
                    target_webhook_url="http://api.local/webhook",
                    webhook_secret=secret,
                ),
            ).unwrap()
            tick = (await suite.tick_component(comp_id)).unwrap()
            assert tick.webhook_deliveries == 1
            assert tick.emitted_count == 2

        assert len(received_bodies) == 2
        verifier = HmacSha256Verifier()
        for body, hdrs in zip(received_bodies, received_headers, strict=True):
            verify = verifier.verify(
                secret=secret.encode("utf-8"),
                payload=body,
                timestamp_unix=int(hdrs["x-integrena-timestamp"]),
                provided_signature=hdrs["x-integrena-signature"],
            )
            assert verify.is_ok


@pytest.mark.integration
async def test_pubsub_outage_adapter_publishes_all_hes_vendors_with_supervisor(
    tmp_path: Path,
) -> None:
    bus = InMemoryEventBus(num_partitions=2)
    pub = InMemoryMessagePublisher(bus)
    await pub.start()
    try:
        adapter = PubSubOutageBusPublisherAdapter(publisher=pub, uri_scheme="memory")
        suite = build_default_utility_suite(
            scale=FleetScale.MINI,
            bronze_storage=FileSystemObjectStorage(tmp_path / "all_hes"),
            outage_publisher=adapter,
        )
        for comp_id in ("hes_itron", "hes_siemens", "hes_zonos"):
            tick = (await suite.tick_component(comp_id)).unwrap()
            assert len(tick.bronze_uris) == 1
            assert tick.emitted_count > 0

        msgs = bus.topic_messages(UtilityTopic.OUTAGES_REALTIME.value)
        assert len(msgs) >= 3

        supervisor = SimulatorEmitterSupervisor(suite, min_tick_interval_seconds=0.05)
        await supervisor.start()
        assert supervisor.is_running is True
        await supervisor.stop()
        assert supervisor.is_running is False
    finally:
        await pub.close()


@pytest.mark.integration
def test_control_plane_rejects_invalid_profiles_unknown_components_bad_bulk() -> None:
    app = create_local_simulators_app(scale=FleetScale.MINI)
    client = TestClient(app)

    assert (
        client.patch("/sim/components/unknown_app", json={"load_profile": "PEAK"}).status_code
        == 404
    )
    assert (
        client.patch("/sim/components/hes_landis_gyr", json={"load_profile": "INVALID"}).status_code
        == 400
    )
    assert (
        client.patch(
            "/sim/components/hes_landis_gyr", json={"health_profile": "BROKEN"}
        ).status_code
        == 400
    )
    assert (
        client.patch(
            "/sim/components/hes_landis_gyr", json={"preset": "NO_SUCH_PRESET"}
        ).status_code
        == 400
    )
    assert (
        client.patch("/sim/components/hes_landis_gyr", json={"batch_size": "ten"}).status_code
        == 400
    )
    assert client.post("/sim/components/bulk-configure", json={"components": {}}).status_code == 400
    assert client.post("/sim/components/unknown_app/tick").status_code == 404
    assert client.get("/mdm/itron-ee/sim/stats").status_code == 200
    assert client.get("/eam/maximo/sim/stats").status_code == 200
    assert client.get("/gis/esri/sim/stats").status_code == 200
    assert client.get("/cis/sap-isu/sim/stats").status_code == 200
    assert client.get("/oms/core/sim/stats").status_code == 200


@pytest.mark.integration
def test_reset_restores_initial_webhook_config() -> None:
    webhooks = InMemoryWebhookTransport()
    app = create_local_simulators_app(scale=FleetScale.MINI, webhook_transport=webhooks)
    client = TestClient(app)

    patch = client.patch(
        "/sim/components/cis_sap_isu",
        json={
            "target_webhook_url": "http://api.local/webhook",
            "webhook_secret": "temp-secret",
        },
    )
    assert patch.status_code == 200
    assert client.post("/sim/components/cis_sap_isu/tick").json()["webhook_deliveries"] == 1

    assert client.post("/sim/reset").status_code == 200
    assert client.post("/sim/components/cis_sap_isu/tick").json()["webhook_deliveries"] == 0


@pytest.mark.integration
def test_faulted_cis_oauth_token_returns_503() -> None:
    app = create_local_simulators_app(scale=FleetScale.MINI)
    client = TestClient(app)

    assert (
        client.patch("/sim/components/cis_sap_isu", json={"health_profile": "FAULTED"}).status_code
        == 200
    )
    assert client.post("/cis/sap-isu/oauth/token").status_code == 503


@pytest.mark.integration
def test_itron_ee_soap_vendor_error_returns_http_200_error_object() -> None:
    app, _state = create_itron_ee_mdm_simulator_app(
        chaos_policy=ChaosPolicy(scripted_sequence=(FaultMode.VENDOR_ERROR,)),
    )
    client = TestClient(app)

    resp = client.post("/soap", content=b"<soap/>")
    assert resp.status_code == 200
    assert "ErrorObject" in resp.text
    assert "ITRON_EE_VENDOR_ERROR" in resp.text


@pytest.mark.integration
def test_itron_ee_soap_blocks_xxe_dtd_declarations() -> None:
    app, _state = create_itron_ee_mdm_simulator_app()
    client = TestClient(app)

    xxe_resp = client.post("/soap", content=b"<!DOCTYPE foo><soap/>")
    assert xxe_resp.status_code == 400
    assert "soapenv:Client" in xxe_resp.text
    assert "DOCTYPE" in xxe_resp.text


@pytest.mark.integration
def test_itron_ee_soap_enforces_max_request_bytes_before_chaos() -> None:
    app, _state = create_itron_ee_mdm_simulator_app(
        chaos_policy=ChaosPolicy(scripted_sequence=(FaultMode.UNAVAILABLE_503,)),
        max_request_bytes=64,
    )
    client = TestClient(app)

    oversize_resp = client.post("/soap", content=b"<soap>" + (b"x" * 128) + b"</soap>")
    assert oversize_resp.status_code == 413
    assert "soapenv:Client" in oversize_resp.text


@pytest.mark.integration
async def test_itron_ee_egress_adapter_round_trip_against_simulator() -> None:
    app, state = create_itron_ee_mdm_simulator_app(
        chaos_policy=ChaosPolicy(scripted_sequence=(FaultMode.ALLOW, FaultMode.VENDOR_ERROR)),
    )
    storage = ObstoreObjectStorage.in_memory()
    ledger = InMemoryDeliveryLedgerStore()
    executor = TwoPhaseDeliveryExecutor(ledger_repo=ledger)
    claim_check = ClaimCheckRouter(storage, threshold_bytes=4096)

    async with AsgiHttpClientAdapter(app) as http_client:
        adapter = ItronEeMdmEgressAdapter(
            endpoint_url="http://simulator.local/soap",
            soap_client=SoapMtlsClient(http_client),
            claim_check_router=claim_check,
            delivery_executor=executor,
        )
        payload = b"<Readings><R v='12.5'/></Readings>"
        sha = hashlib.sha256(payload).hexdigest()

        ok_receipt = (
            await adapter.deliver_silver_batch(
                payload_bytes=payload,
                idempotency_key="iee-sim-ok-1",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_sim_1",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=1,
                    payload_sha256=sha,
                ),
            )
        ).unwrap()
        assert ok_receipt.external_ack_id is not None
        assert ok_receipt.external_ack_id.startswith("ITRON-EE-ACK-")
        assert state.soap_receipts.total_count == 1

        err_res = await adapter.deliver_silver_batch(
            payload_bytes=payload,
            idempotency_key="iee-sim-err-2",
            metadata=BatchDeliveryMetadata(
                batch_id="ig_bat_sim_2",
                hes_vendor=HesVendor.ITRON.value,
                record_count=1,
                payload_sha256=sha,
            ),
        )
        assert err_res.is_err
        assert err_res.unwrap_err().code == "ITRON_EE_SOAP_ERROR"


@pytest.mark.integration
def test_siemens_zonos_pull_extracts_drop_bronze_files(tmp_path: Path) -> None:
    storage = FileSystemObjectStorage(tmp_path / "hes_pull_bronze")
    sie_app, sie_state = create_siemens_simulator_app(bronze_storage=storage)
    zon_app, zon_state = create_zonos_simulator_app(bronze_storage=storage)

    start_utc = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)
    end_utc = start_utc + timedelta(hours=2)

    sie_client = TestClient(sie_app)
    sie_resp = sie_client.post(
        "/energyip/v1/reads/extract",
        json={
            "slice_id": "sie-001",
            "meter_identifiers": ["SIE-4200003"],
            "interval_start": start_utc.isoformat(),
            "interval_end": end_utc.isoformat(),
        },
    )
    assert sie_resp.status_code == 202
    assert sie_resp.json()["bronzeUri"] is not None
    assert sie_state.extract_requests[0].dropped_bronze_uri is not None

    zon_client = TestClient(zon_app)
    zon_resp = zon_client.post(
        "/api/dbread/profiles/extract",
        json={
            "sliceId": "zon-001",
            "meterSerials": ["ZON-4200004"],
            "fromUtc": start_utc.isoformat(),
            "toUtc": end_utc.isoformat(),
        },
    )
    assert zon_resp.status_code == 202
    assert zon_resp.json()["bronzeUri"] is not None
    assert zon_state.extract_requests[0].dropped_bronze_uri is not None


@pytest.mark.integration
def test_siemens_zonos_pull_extracts_reject_inverted_time_windows() -> None:
    sie_app, _ = create_siemens_simulator_app()
    zon_app, _ = create_zonos_simulator_app()
    ts = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)

    sie_bad = TestClient(sie_app).post(
        "/energyip/v1/reads/extract",
        json={
            "slice_id": "sie-bad",
            "meter_identifiers": ["SIE-4200003"],
            "interval_start": ts.isoformat(),
            "interval_end": (ts - timedelta(minutes=15)).isoformat(),
        },
    )
    assert sie_bad.status_code == 400
    assert sie_bad.json()["error"] == "INVALID_TIME_RANGE"

    zon_bad = TestClient(zon_app).post(
        "/api/dbread/profiles/extract",
        json={
            "sliceId": "zon-bad",
            "meterSerials": ["ZON-4200004"],
            "fromUtc": ts.isoformat(),
            "toUtc": ts.isoformat(),
        },
    )
    assert zon_bad.status_code == 400
    assert zon_bad.json()["error"] == "INVALID_TIME_RANGE"


@pytest.mark.integration
def test_control_cli_returns_nonzero_on_http_transport_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    def _failing_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    rc = sim_ctl_main(["status"], transport=httpx.MockTransport(_failing_handler))
    assert rc == 1
    assert "connection refused" in capsys.readouterr().err


@pytest.mark.integration
def test_control_cli_reads_webhook_secret_from_env(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    app = create_local_simulators_app(scale=FleetScale.MINI)
    client = TestClient(app)
    transport = httpx.MockTransport(
        lambda req: httpx.Response(
            status_code=(
                res := client.request(
                    req.method,
                    str(req.url.raw_path.decode("ascii")),
                    content=req.content,
                    headers=dict(req.headers),
                )
            ).status_code,
            content=res.content,
            headers=dict(res.headers),
        )
    )
    monkeypatch.setenv("TEST_SIM_WH_SECRET", "env-loaded-hmac-secret")
    rc = sim_ctl_main(
        [
            "set",
            "cis_sap_isu",
            "--webhook-url",
            "http://api.local/webhook",
            "--webhook-secret-env",
            "TEST_SIM_WH_SECRET",
        ],
        transport=transport,
    )
    assert rc == 0
    assert json.loads(capsys.readouterr().out)["component_id"] == "cis_sap_isu"
