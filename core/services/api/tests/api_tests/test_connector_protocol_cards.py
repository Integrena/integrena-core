"""Focused SRP HTTP tests for protocol connector cards, SSRF guards, and live protocol probes."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from config import RuntimeSettings

from ._connection_test_fakes import (
    FakeSyncOrchestrator,
    InMemoryConnectionRepo,
    InMemorySyncRunRepo,
)
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


@pytest.mark.unit
def test_connector_catalog_exposes_kafka_sftp_webhook_protocol_cards() -> None:
    oidc = OidcTestHarness()
    conn_repo = InMemoryConnectionRepo()
    ops_store = InMemoryPlatformOpsStore()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            connection_repo=conn_repo,
            allow_http_endpoints=True,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    resp = client.get("/api/v1/connections/catalog", headers=op_headers)
    assert resp.status_code == 200
    vendors = {item["vendor"]: item for item in resp.json()["items"]}
    assert "kafka" in vendors and vendors["kafka"]["protocol"] == "KAFKA"
    assert "sftp" in vendors and vendors["sftp"]["protocol"] == "SFTP"
    assert "webhook" in vendors and vendors["webhook"]["protocol"] == "WEBHOOK"
    assert "rabbitmq" not in vendors
    assert "mqtt" not in vendors

    create_kafka = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "redpanda-local",
            "name": "Local Redpanda Event Bus",
            "category": "MESSAGING",
            "vendor": "kafka",
            "protocol": "KAFKA",
            "endpoint_url": "redpanda:9092",
            "auth_type": "NONE",
        },
    )
    assert create_kafka.status_code == 201
    assert create_kafka.json()["protocol"] == "KAFKA"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connections_delete_remove_entity_ssrf_protocol_probes() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    conn_repo = InMemoryConnectionRepo()
    run_repo = InMemorySyncRunRepo()
    orch = FakeSyncOrchestrator()

    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orch,
            allow_http_endpoints=True,
        ),
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    imds_resp = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "bad-imds",
            "name": "Bad IMDS",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://169.254.169.254/latest/meta-data",
            "auth_type": "NONE",
        },
    )
    assert imds_resp.status_code == 422

    created = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "sap-lifecycle",
            "name": "SAP Lifecycle",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://127.0.0.1:9100/cis/sap-isu",
            "auth_type": "API_KEY",
            "secret_ref": "sap_key",
        },
    )
    assert created.status_code == 201
    conn_id = created.json()["id"]

    cleared = client.patch(
        f"/api/v1/connections/{conn_id}",
        headers=op_headers,
        json={"auth_type": "NONE", "secret_ref": None},
    )
    assert cleared.status_code == 200
    assert cleared.json()["secret_ref"] is None

    saved_ent = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "Consumers",
                    "canonical_entity_type": "CONSUMER",
                    "is_enabled": True,
                    "sync_mode": "SCHEDULED",
                    "schedule_interval": "15m",
                }
            ]
        },
    )
    assert saved_ent.status_code == 200
    ent_id = saved_ent.json()["items"][0]["id"]

    ent_runs = client.get(
        f"/api/v1/connections/{conn_id}/entities/{ent_id}/runs", headers=op_headers
    )
    assert ent_runs.status_code == 200
    assert ent_runs.json()["items"] == []

    rem_ent = client.delete(f"/api/v1/connections/{conn_id}/entities/{ent_id}", headers=op_headers)
    assert rem_ent.status_code == 204

    assert client.delete(f"/api/v1/connections/{conn_id}", headers=op_headers).status_code == 403
    assert client.delete(f"/api/v1/connections/{conn_id}", headers=admin_headers).status_code == 204
    assert client.get(f"/api/v1/connections/{conn_id}", headers=op_headers).status_code == 404

    sftp_conn = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "sftp-drop",
            "name": "SFTP Drop",
            "category": "HES",
            "vendor": "sftp",
            "protocol": "SFTP",
            "endpoint_url": "sftp://127.0.0.1:65432/uploads",
            "auth_type": "NONE",
        },
    )
    assert sftp_conn.status_code == 201
    sftp_id = sftp_conn.json()["id"]
    assert (
        client.post(f"/api/v1/connections/{sftp_id}/discover", headers=op_headers).status_code
        == 422
    )
    probe_sftp = client.post(f"/api/v1/connections/{sftp_id}/test", headers=op_headers)
    assert probe_sftp.status_code == 200
    assert probe_sftp.json()["status"] == "UNREACHABLE"

    wh_conn = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "webhook-partner",
            "name": "Webhook Partner",
            "category": "MESSAGING",
            "vendor": "webhook",
            "protocol": "WEBHOOK",
            "endpoint_url": "https://partner.utility.internal/hooks",
            "auth_type": "NONE",
        },
    )
    assert wh_conn.status_code == 201
    wh_id = wh_conn.json()["id"]
    probe_wh = client.post(f"/api/v1/connections/{wh_id}/test", headers=op_headers)
    assert probe_wh.status_code == 200
    assert probe_wh.json()["status"] == "HEALTHY"


@pytest.mark.unit
def test_kafka_probe_reports_unreachable_when_all_bootstrap_brokers_down() -> None:
    oidc = OidcTestHarness()
    conn_repo = InMemoryConnectionRepo()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            connection_repo=conn_repo,
            allow_http_endpoints=True,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    k_conn = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "kafka-probe-fail",
            "name": "Kafka Probe Fail",
            "category": "MESSAGING",
            "vendor": "kafka",
            "protocol": "KAFKA",
            "endpoint_url": "127.0.0.1:65431,127.0.0.1:65433",
            "auth_type": "NONE",
        },
    )
    assert k_conn.status_code == 201
    k_probe = client.post(f"/api/v1/connections/{k_conn.json()['id']}/test", headers=op_headers)
    assert k_probe.status_code == 200
    assert k_probe.json()["status"] == "UNREACHABLE"
