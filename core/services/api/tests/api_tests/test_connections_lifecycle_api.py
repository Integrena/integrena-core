"""Focused SRP HTTP lifecycle test for Connections CRUD, Discovery, Schedules, Sync, and Ingress."""

from __future__ import annotations

import json
import time

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from config import RuntimeSettings
from security import HmacSha256Signer

from ._connection_test_fakes import (
    FakeDiscoveryConnector,
    FakeSecretProvider,
    FakeSyncOrchestrator,
    InMemoryConnectionRepo,
    InMemoryRawEventRepo,
    InMemorySyncRunRepo,
    InMemoryWebhookEndpointRepo,
)
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


@pytest.mark.unit
def test_connections_full_lifecycle_discover_schedule_sync_webhook() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    conn_repo = InMemoryConnectionRepo()
    run_repo = InMemorySyncRunRepo()
    raw_repo = InMemoryRawEventRepo()
    wh_repo = InMemoryWebhookEndpointRepo()
    orchestrator = FakeSyncOrchestrator()
    discovery = FakeDiscoveryConnector()
    secrets = FakeSecretProvider(
        {
            "sap_webhook_hmac": "super-secret-signing-key",
            "sap_isu_oauth": "oauth-bearer-token-123",
        }
    )

    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            raw_event_repo=raw_repo,
            webhook_endpoint_repo=wh_repo,
            discovery_connector=discovery,
            sync_orchestrator=orchestrator,
            secret_provider=secrets,
            allow_http_endpoints=True,
        ),
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    cat_resp = client.get("/api/v1/connections/catalog", headers=op_headers)
    assert cat_resp.status_code == 200
    assert len(cat_resp.json()["items"]) >= 9

    create_resp = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "sap-isu-test",
            "name": "SAP IS-U Test",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://localhost:9100/enterprise",
            "auth_type": "OAUTH2_CC",
            "secret_ref": "sap_isu_oauth",
        },
    )
    assert create_resp.status_code == 201
    conn_id = create_resp.json()["id"]

    dup_resp = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "sap-isu-test",
            "name": "Duplicate",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://localhost:9100/enterprise",
        },
    )
    assert dup_resp.status_code == 409

    test_resp = client.post(f"/api/v1/connections/{conn_id}/test", headers=op_headers)
    assert test_resp.status_code == 200
    assert test_resp.json()["status"] == "HEALTHY"
    assert discovery.last_headers == {"Authorization": "Bearer oauth-bearer-token-123"}

    disc_resp = client.post(f"/api/v1/connections/{conn_id}/discover", headers=op_headers)
    assert disc_resp.status_code == 200
    assert len(disc_resp.json()["items"]) == 2
    assert discovery.last_headers == {"Authorization": "Bearer oauth-bearer-token-123"}

    save_ent_resp = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "MeterAssets",
                    "canonical_entity_type": "METER_ASSET",
                    "is_enabled": True,
                    "sync_mode": "SCHEDULED",
                    "schedule_interval": "15m",
                },
                {
                    "source_entity_name": "ServiceOrders",
                    "canonical_entity_type": "SERVICE_ORDER",
                    "is_enabled": True,
                    "sync_mode": "WEBHOOK",
                },
            ]
        },
    )
    assert save_ent_resp.status_code == 200
    entities = save_ent_resp.json()["items"]
    assert len(entities) == 2
    assert len(orchestrator.schedules) == 1

    meter_entity = next(e for e in entities if e["source_entity_name"] == "MeterAssets")
    so_entity = next(e for e in entities if e["source_entity_name"] == "ServiceOrders")

    create_ep_resp = client.post(
        "/api/v1/webhook-endpoints",
        headers=op_headers,
        json={
            "endpoint_slug": "sap-isu-test",
            "name": "SAP IS-U Inbound Gateway",
            "verification_strategy": "HMAC_SHA256",
            "primary_secret_ref": "sap_webhook_hmac",
            "bound_connection_id": conn_id,
        },
    )
    assert create_ep_resp.status_code == 201
    ep_id = create_ep_resp.json()["id"]
    add_route_resp = client.post(
        f"/api/v1/webhook-endpoints/{ep_id}/routes",
        headers=op_headers,
        json={
            "event_pattern": "service_order.updated",
            "payload_semantic": "DATA",
            "dispatch_mode": "SYNC_ENTITY",
            "target_ref": so_entity["id"],
            "priority": 10,
        },
    )
    assert add_route_resp.status_code == 201
    add_meter_route = client.post(
        f"/api/v1/webhook-endpoints/{ep_id}/routes",
        headers=op_headers,
        json={
            "event_pattern": "meter.updated",
            "payload_semantic": "DATA",
            "dispatch_mode": "SYNC_ENTITY",
            "target_ref": meter_entity["id"],
            "priority": 10,
        },
    )
    assert add_meter_route.status_code == 201

    sync_resp = client.post(
        f"/api/v1/connections/{conn_id}/entities/{meter_entity['id']}/sync",
        headers=op_headers,
    )
    assert sync_resp.status_code == 202
    assert sync_resp.json()["temporal_workflow_id"] == f"wf-sync-{meter_entity['id']}"

    wh_body = json.dumps(
        {
            "event_type": "service_order.updated",
            "records": [{"external_order_id": "SO-WH-1", "service_point_id": "SP-1"}],
        }
    ).encode("utf-8")
    bad_wh = client.post(
        "/api/v1/ingress/sap-isu-test",
        content=wh_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(int(time.time())),
            "X-Integrena-Signature": "sha256=" + ("0" * 64),
        },
    )
    assert bad_wh.status_code == 401

    ts_now = int(time.time())
    sig = (
        HmacSha256Signer()
        .sign(secret=b"super-secret-signing-key", payload=wh_body, timestamp_unix=ts_now)
        .unwrap()
    )
    ok_wh = client.post(
        "/api/v1/ingress/sap-isu-test",
        content=wh_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts_now),
            "X-Integrena-Signature": f"sha256={sig}",
        },
    )
    assert ok_wh.status_code == 202
    assert ok_wh.json()["records_accepted"] == 1
    assert len(raw_repo.events) == 1
    assert orchestrator.triggered[-1][3] == raw_repo.events[0].id

    reset_resp = client.post(
        f"/api/v1/connections/{conn_id}/entities/{meter_entity['id']}/reset-checkpoint",
        headers=admin_headers,
        json={"reason": "Force full master data resync"},
    )
    assert reset_resp.status_code == 200
    assert reset_resp.json()["checkpoint_cursor"] is None

    runs_resp = client.get(f"/api/v1/connections/{conn_id}/runs", headers=op_headers)
    assert runs_resp.status_code == 200
    assert len(runs_resp.json()["items"]) == 2

    list_resp = client.get("/api/v1/connections", headers=op_headers)
    assert list_resp.status_code == 200
    assert len(list_resp.json()["items"]) == 1

    detail_resp = client.get(f"/api/v1/connections/{conn_id}", headers=op_headers)
    assert detail_resp.status_code == 200
    assert detail_resp.json()["connection"]["slug"] == "sap-isu-test"

    patch_resp = client.patch(
        f"/api/v1/connections/{conn_id}",
        headers=op_headers,
        json={"name": "SAP IS-U Updated", "endpoint_url": "http://localhost:9100/enterprise"},
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["name"] == "SAP IS-U Updated"

    switch_manual = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "MeterAssets",
                    "canonical_entity_type": "METER_ASSET",
                    "is_enabled": True,
                    "sync_mode": "MANUAL",
                }
            ]
        },
    )
    assert switch_manual.status_code == 200
    assert len(orchestrator.schedules) == 0

    assert client.post("/api/v1/ingress/sap-isu-test", content=wh_body).status_code == 401
    bad_ts = client.post(
        "/api/v1/ingress/sap-isu-test",
        content=wh_body,
        headers={"X-Integrena-Timestamp": "not-an-int", "X-Integrena-Signature": "abc"},
    )
    assert bad_ts.status_code == 401

    wrong_mode_body = json.dumps({"event_type": "meter.updated", "records": []}).encode("utf-8")
    wrong_mode_sig = (
        HmacSha256Signer()
        .sign(secret=b"super-secret-signing-key", payload=wrong_mode_body, timestamp_unix=ts_now)
        .unwrap()
    )
    wrong_mode = client.post(
        "/api/v1/ingress/sap-isu-test",
        content=wrong_mode_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts_now),
            "X-Integrena-Signature": f"sha256={wrong_mode_sig}",
        },
    )
    assert wrong_mode.status_code == 409

    too_big = client.post(
        "/api/v1/ingress/sap-isu-test",
        content=b"x" * (2 * 1024 * 1024 + 16),
    )
    assert too_big.status_code == 413

    bad_mtls = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "bad-mtls-conn",
            "name": "Bad mTLS",
            "category": "HES",
            "vendor": "landis_gyr",
            "protocol": "REST",
            "endpoint_url": "http://localhost:9100/hes",
            "auth_type": "MTLS",
            "mtls_cert_path": "../../etc/passwd",
        },
    )
    assert bad_mtls.status_code == 422

    assert client.get("/api/v1/connections/missing", headers=op_headers).status_code == 404
    assert client.post("/api/v1/connections/missing/test", headers=op_headers).status_code == 404
    assert (
        client.post("/api/v1/connections/missing/discover", headers=op_headers).status_code == 404
    )
    assert client.delete("/api/v1/connections/missing", headers=admin_headers).status_code == 404

    del_resp = client.delete(f"/api/v1/connections/{conn_id}", headers=admin_headers)
    assert del_resp.status_code == 204
    assert len(orchestrator.schedules) == 0
