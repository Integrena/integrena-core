"""Focused SRP HTTP tests for entity sync control, removal, connection scoping, and Claim-Check."""

from __future__ import annotations

import json
import time

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    SyncMode,
)
from security import HmacSha256Signer
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

from ._connection_test_fakes import (
    FakeSecretProvider,
    FakeSyncOrchestrator,
    InMemoryConnectionRepo,
    InMemoryRawEventRepo,
    InMemorySyncRunRepo,
    InMemoryWebhookEndpointRepo,
)
from ._fakes import FakeObjectStorage, InMemoryPlatformOpsStore, OidcTestHarness


@pytest.mark.unit
def test_entity_sync_override_stop_clears_schedule() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    conn_repo = InMemoryConnectionRepo()
    run_repo = InMemorySyncRunRepo()
    orchestrator = FakeSyncOrchestrator()

    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orchestrator,
            allow_http_endpoints=True,
        ),
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    created = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "sap-isu-ops",
            "name": "SAP IS-U Ops",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://localhost:9100/enterprise",
            "auth_type": "NONE",
        },
    )
    assert created.status_code == 201
    conn_id = created.json()["id"]

    saved = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "MeterAssets",
                    "canonical_entity_type": "METER_ASSET",
                    "is_enabled": True,
                    "sync_mode": "SCHEDULED",
                    "sync_strategy": "FULL_REFRESH",
                    "sync_from": "LAST_30D",
                    "schedule_interval": "15m",
                    "entity_schema": {
                        "primary_key": "meter_serial",
                        "fields": [
                            {"name": "meter_serial", "field_type": "string", "nullable": False}
                        ],
                    },
                },
            ]
        },
    )
    assert saved.status_code == 200
    meter_ent = saved.json()["items"][0]
    assert meter_ent["sync_strategy"] == "FULL_REFRESH"
    assert meter_ent["sync_from"] == "LAST_30D"

    run1 = client.post(
        f"/api/v1/connections/{conn_id}/entities/{meter_ent['id']}/sync",
        headers=op_headers,
        json={"sync_strategy": "INCREMENTAL"},
    )
    assert run1.status_code == 202
    assert run1.json()["sync_strategy"] == "INCREMENTAL"
    assert orchestrator.triggered_strategies[-1] == "INCREMENTAL"

    stop_resp = client.post(
        f"/api/v1/connections/{conn_id}/entities/{meter_ent['id']}/stop",
        headers=op_headers,
        json={"clear_schedule": True},
    )
    assert stop_resp.status_code == 200
    stop_data = stop_resp.json()
    assert stop_data["canceled_run_ids"] == [run1.json()["id"]]
    assert stop_data["schedule_cleared"] is True
    assert stop_data["entity"]["sync_mode"] == "MANUAL"
    assert orchestrator.canceled_workflows == [f"wf-sync-{meter_ent['id']}"]

    after_runs = client.get(
        f"/api/v1/connections/{conn_id}/entities/{meter_ent['id']}/runs",
        headers=op_headers,
    )
    assert after_runs.json()["items"][0]["status"] == "CANCELED"


@pytest.mark.unit
def test_entity_remove_endpoint_deletes_subscription() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    conn_repo = InMemoryConnectionRepo()
    run_repo = InMemorySyncRunRepo()
    orchestrator = FakeSyncOrchestrator()

    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orchestrator,
            allow_http_endpoints=True,
        ),
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    created = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "sap-isu-rm",
            "name": "SAP IS-U Remove",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://localhost:9100/enterprise",
            "auth_type": "NONE",
        },
    )
    assert created.status_code == 201
    conn_id = created.json()["id"]

    saved = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "MeterAssets",
                    "canonical_entity_type": "METER_ASSET",
                    "is_enabled": True,
                    "sync_mode": "MANUAL",
                },
                {
                    "source_entity_name": "ServiceOrders",
                    "canonical_entity_type": "SERVICE_ORDER",
                    "is_enabled": True,
                    "sync_mode": "MANUAL",
                },
            ]
        },
    )
    assert saved.status_code == 200
    entities = saved.json()["items"]
    meter_ent = next(e for e in entities if e["source_entity_name"] == "MeterAssets")
    order_ent = next(e for e in entities if e["source_entity_name"] == "ServiceOrders")

    del_resp = client.delete(
        f"/api/v1/connections/{conn_id}/entities/{order_ent['id']}",
        headers=op_headers,
    )
    assert del_resp.status_code == 204
    detail = client.get(f"/api/v1/connections/{conn_id}", headers=op_headers)
    assert [e["id"] for e in detail.json()["entities"]] == [meter_ent["id"]]


@pytest.mark.unit
def test_webhook_spills_large_payload_to_claim_check() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    conn_repo = InMemoryConnectionRepo()
    run_repo = InMemorySyncRunRepo()
    raw_repo = InMemoryRawEventRepo()
    orchestrator = FakeSyncOrchestrator()
    storage = FakeObjectStorage()

    conn = ConnectionSpec.create(
        slug="wh-large-conn",
        name="Large Webhook Conn",
        category="ERP",
        vendor="sap_isu",
        protocol=ConnectionProtocol.WEBHOOK,
        endpoint_url="http://localhost:9100/enterprise",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[conn.id] = conn
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Consumers",
        canonical_entity_type="consumer",
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    conn_repo.entities[entity.id] = entity
    wh_repo = InMemoryWebhookEndpointRepo()
    ep = WebhookEndpoint.create(
        endpoint_slug="wh-large-conn",
        name="Large Webhook Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="wh_secret_ref",
        bound_connection_id=conn.id,
    ).unwrap()
    wh_repo.endpoints[ep.id] = ep
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=entity.id,
    ).unwrap()
    wh_repo.routes[route.id] = route

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orchestrator,
            raw_event_repo=raw_repo,
            webhook_endpoint_repo=wh_repo,
            object_storage=storage,
            secret_provider=FakeSecretProvider({"wh_secret_ref": "test-webhook-signing-secret"}),
            allow_http_endpoints=True,
        )
    )
    client = TestClient(app)

    large_body = json.dumps(
        {
            "records": [
                {
                    "account_number": "ACCT-WH-LARGE",
                    "full_name": "Ada Byron",
                    "notes": "z" * 115_000,
                }
            ]
        }
    ).encode("utf-8")
    ts = int(time.time())
    sig = (
        HmacSha256Signer()
        .sign(secret=b"test-webhook-signing-secret", payload=large_body, timestamp_unix=ts)
        .unwrap()
    )
    resp = client.post(
        "/api/v1/ingress/wh-large-conn",
        content=large_body,
        headers={"X-Integrena-Signature": sig, "X-Integrena-Timestamp": str(ts)},
    )
    assert resp.status_code == 202
    assert len(storage.blobs) == 1
    spilled_uri = next(iter(storage.blobs.keys()))
    assert spilled_uri.startswith("bronze/ingress-wh-large-conn/")
    assert len(raw_repo.events) == 1
    saved_raw = raw_repo.events[0]
    assert saved_raw.request_payload_json is None
    assert saved_raw.bronze_uri == spilled_uri
