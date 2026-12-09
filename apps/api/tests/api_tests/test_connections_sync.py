"""API tests for Phase 7C Self-Service Connections, Entity Discovery, Sync, and Webhooks."""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime

import pytest
from fastapi.testclient import TestClient
from temporalio.client import Client

from api.adapters.temporal_ops import TemporalOpsAdapter
from api.main import create_app
from api.ports import ApiRuntime
from canonical import (
    CanonicalSyncEntityType,
    ConnectionEntityConfig,
    ConnectionSpec,
    DomainError,
    RawEventAudit,
    Result,
    SyncRun,
)
from connectors.discovery import DiscoveredEntityField, DiscoveredEntitySchema, EntityBatchPage
from security import HmacSha256Signer
from temporal import TemporalConnectionConfig

from ._fakes import InMemoryOpsStore, OidcTestHarness


class _InMemoryConnectionRepo:
    def __init__(self) -> None:
        self.connections: dict[str, ConnectionSpec] = {}
        self.entities: dict[str, ConnectionEntityConfig] = {}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self.connections.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self.connections.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self.connections.values() if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self.connections[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        removed = self.connections.pop(connection_id, None) is not None
        for eid in [k for k, v in self.entities.items() if v.connection_id == connection_id]:
            self.entities.pop(eid, None)
        return Result.ok(removed)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(e for e in self.entities.values() if e.connection_id == connection_id)

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(self.entities.values())

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self.entities.get(entity_id)

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        self.entities[entity.id] = entity
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        existing = self.entities.get(entity_id)
        if existing is None:
            return Result.fail(
                DomainError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{entity_id}' not found",
                    remediation_hint="Save entity first",
                )
            )
        updated = replace(
            existing,
            checkpoint_cursor=checkpoint_cursor,
            total_records_synced=existing.total_records_synced + max(0, records_synced_delta),
            last_synced_at_utc=synced_at_utc,
            updated_at_utc=synced_at_utc,
        )
        self.entities[entity_id] = updated
        return Result.ok(updated)

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.entities.pop(entity_id, None) is not None)


class _InMemorySyncRunRepo:
    def __init__(self) -> None:
        self.runs: dict[str, SyncRun] = {}

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs[run.id] = run
        return Result.ok(run)

    async def list_runs_by_connection(
        self, connection_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = connection_id
        return tuple(list(self.runs.values())[offset : offset + limit])

    async def count_runs_by_connection(self, connection_id: str) -> int:
        _ = connection_id
        return len(self.runs)


class _InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: list[RawEventAudit] = []

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.id == event_id), None)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.payload_sha256 == payload_sha256), None)

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                e
                for e in self.events
                if e.source_system == source_system
                and e.event_type == event_type
                and e.external_dedup_key == external_dedup_key
            ),
            None,
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.events.append(event)
        return Result.ok(event)


class _FakeDiscoveryConnector:
    def __init__(self) -> None:
        self.last_headers: Mapping[str, str] | None = None

    async def test_connection(
        self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
    ) -> Result[str, DomainError]:
        self.last_headers = headers
        return Result.ok(f"HTTP 200 OK ({endpoint_url}/health)")

    async def discover_entities(
        self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
        _ = (endpoint_url, vendor)
        self.last_headers = headers
        return Result.ok(
            (
                DiscoveredEntitySchema(
                    name="MeterAssets",
                    canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
                    primary_key="meter_serial",
                    description="Smart meter fleet",
                    fields=(DiscoveredEntityField("meter_serial", "string", False),),
                ),
                DiscoveredEntitySchema(
                    name="ServiceOrders",
                    canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER,
                    primary_key="external_order_id",
                    description="CIS orders",
                    fields=(DiscoveredEntityField("external_order_id", "string", False),),
                ),
            )
        )

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, cursor, headers)
        return Result.ok(EntityBatchPage(entity_name=entity_name, records=()))


class _FakeSyncOrchestrator:
    def __init__(self) -> None:
        self.schedules: dict[str, str] = {}
        self.triggered: list[tuple[str, str, str, str | None]] = []

    async def upsert_sync_schedule(
        self,
        *,
        schedule_id: str,
        connection_id: str,
        connection_entity_id: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]:
        _ = (connection_id, connection_entity_id)
        self.schedules[schedule_id] = schedule_interval
        return Result.ok(schedule_id)

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        self.schedules.pop(schedule_id, None)
        return Result.ok(None)

    async def trigger_master_data_sync(
        self,
        *,
        connection_id: str,
        connection_entity_id: str,
        trigger_type: str,
        correlation_id: str,
        sync_run_id: str | None = None,
        raw_event_audit_id: str | None = None,
    ) -> Result[str, DomainError]:
        _ = (correlation_id, sync_run_id)
        self.triggered.append(
            (connection_id, connection_entity_id, trigger_type, raw_event_audit_id)
        )
        return Result.ok(f"wf-sync-{connection_entity_id}")


class _FakeSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        val = self._secrets.get(secret_ref)
        if val is None:
            return Result.fail(
                DomainError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' not found",
                    remediation_hint="Configure secret",
                )
            )
        return Result.ok(val)


@pytest.mark.unit
def test_connections_full_lifecycle_discover_schedule_sync_webhook() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    orchestrator = _FakeSyncOrchestrator()
    discovery = _FakeDiscoveryConnector()
    secrets = _FakeSecretProvider(
        {
            "sap_webhook_hmac": "super-secret-signing-key",
            "sap_isu_oauth": "oauth-bearer-token-123",
        }
    )

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            raw_event_repo=raw_repo,
            discovery_connector=discovery,
            sync_orchestrator=orchestrator,
            secret_provider=secrets,
            allow_http_endpoints=True,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    # 1. Catalog returns all connector cards
    cat_resp = client.get("/api/v1/connections/catalog", headers=op_headers)
    assert cat_resp.status_code == 200
    assert len(cat_resp.json()["items"]) >= 9

    # 2. Create connection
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

    # Duplicate slug -> 409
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

    # 3. Test Connection (verifies auth header propagation from secret_ref)
    test_resp = client.post(f"/api/v1/connections/{conn_id}/test", headers=op_headers)
    assert test_resp.status_code == 200
    assert test_resp.json()["status"] == "HEALTHY"
    assert discovery.last_headers == {"Authorization": "Bearer oauth-bearer-token-123"}

    # 4. Discover Entities
    disc_resp = client.post(f"/api/v1/connections/{conn_id}/discover", headers=op_headers)
    assert disc_resp.status_code == 200
    assert len(disc_resp.json()["items"]) == 2
    assert discovery.last_headers == {"Authorization": "Bearer oauth-bearer-token-123"}

    # Fail-closed: WEBHOOK mode without webhook_secret_ref must be rejected with 422
    unauth_wh_cfg = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "ServiceOrders",
                    "canonical_entity_type": "SERVICE_ORDER",
                    "is_enabled": True,
                    "sync_mode": "WEBHOOK",
                }
            ]
        },
    )
    assert unauth_wh_cfg.status_code == 422

    # 5. Select entities: MeterAssets (SCHEDULED 15m) + ServiceOrders (WEBHOOK with secret_ref)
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
                    "webhook_secret_ref": "sap_webhook_hmac",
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

    # 6. Manual Sync Now
    sync_resp = client.post(
        f"/api/v1/connections/{conn_id}/entities/{meter_entity['id']}/sync",
        headers=op_headers,
    )
    assert sync_resp.status_code == 202
    assert sync_resp.json()["temporal_workflow_id"] == f"wf-sync-{meter_entity['id']}"

    # 7. Inbound HMAC-verified webhook
    wh_body = json.dumps(
        {"records": [{"external_order_id": "SO-WH-1", "service_point_id": "SP-1"}]}
    ).encode("utf-8")
    # Invalid signature -> 401
    bad_wh = client.post(
        f"/api/v1/webhooks/connections/{conn_id}/{so_entity['id']}",
        content=wh_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(int(time.time())),
            "X-Integrena-Signature": "sha256=" + ("0" * 64),
        },
    )
    assert bad_wh.status_code == 401

    # Valid signature -> 202
    ts_now = int(time.time())
    sig = (
        HmacSha256Signer()
        .sign(
            secret=b"super-secret-signing-key",
            payload=wh_body,
            timestamp_unix=ts_now,
        )
        .unwrap()
    )
    ok_wh = client.post(
        f"/api/v1/webhooks/connections/{conn_id}/{so_entity['id']}",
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
    # Verify Claim-Check reference passed into Temporal instead of raw inline payload
    assert orchestrator.triggered[-1][3] == raw_repo.events[0].id

    # 8. Reset checkpoint requires admin
    reset_resp = client.post(
        f"/api/v1/connections/{conn_id}/entities/{meter_entity['id']}/reset-checkpoint",
        headers=admin_headers,
        json={"reason": "Force full master data resync"},
    )
    assert reset_resp.status_code == 200
    assert reset_resp.json()["checkpoint_cursor"] is None

    # 9. List runs, list connections, get detail, update connection, switch schedule -> manual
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

    # Switch MeterAssets from SCHEDULED to MANUAL -> deletes Temporal schedule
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

    # Webhook error paths: missing headers, bad timestamp, non-webhook entity, invalid JSON
    missing_hdr = client.post(
        f"/api/v1/webhooks/connections/{conn_id}/{so_entity['id']}",
        content=wh_body,
    )
    assert missing_hdr.status_code == 401

    bad_ts = client.post(
        f"/api/v1/webhooks/connections/{conn_id}/{so_entity['id']}",
        content=wh_body,
        headers={"X-Integrena-Timestamp": "not-an-int", "X-Integrena-Signature": "abc"},
    )
    assert bad_ts.status_code == 401

    wrong_mode = client.post(
        f"/api/v1/webhooks/connections/{conn_id}/{meter_entity['id']}",
        content=wh_body,
    )
    assert wrong_mode.status_code == 422

    # Oversized webhook body (>2 MiB) -> 413 PAYLOAD_TOO_LARGE
    too_big = client.post(
        f"/api/v1/webhooks/connections/{conn_id}/{so_entity['id']}",
        content=b"x" * (2 * 1024 * 1024 + 16),
    )
    assert too_big.status_code == 413

    # Path traversal in mtls_cert_path -> 422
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

    # 404 paths
    assert client.get("/api/v1/connections/missing", headers=op_headers).status_code == 404
    assert client.post("/api/v1/connections/missing/test", headers=op_headers).status_code == 404
    assert (
        client.post("/api/v1/connections/missing/discover", headers=op_headers).status_code == 404
    )
    assert client.delete("/api/v1/connections/missing", headers=admin_headers).status_code == 404

    # 10. Delete connection tears down cleanly
    del_resp = client.delete(f"/api/v1/connections/{conn_id}", headers=admin_headers)
    assert del_resp.status_code == 204
    assert len(orchestrator.schedules) == 0


@pytest.mark.unit
async def test_temporal_ops_adapter_sync_methods_fail_closed_when_unreachable() -> None:
    async def _failing_connector(_cfg: TemporalConnectionConfig) -> Client:
        raise RuntimeError("temporal offline")

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="127.0.0.1:7233"),
        client_connector=_failing_connector,
    )
    assert (
        await adapter.upsert_sync_schedule(
            schedule_id="s1",
            connection_id="c1",
            connection_entity_id="e1",
            schedule_interval="15m",
        )
    ).is_err
    assert (await adapter.delete_sync_schedule(schedule_id="s1")).is_err
    assert (
        await adapter.trigger_master_data_sync(
            connection_id="c1",
            connection_entity_id="e1",
            trigger_type="MANUAL",
            correlation_id="corr-1",
        )
    ).is_err
