"""API tests for Phase 7C Self-Service Connections, Entity Discovery, Sync, and Webhooks."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from temporalio.client import Client

from api.adapters.cert_health import RepositoryConnectionHealthAdapter
from api.adapters.temporal_ops import TemporalOpsAdapter
from api.application.connections import (
    DiscoverConnectionEntitiesUseCase,
    UpdateConnectionCommand,
    UpdateConnectionUseCase,
)
from api.application.connections import (
    TestConnectionUseCase as ConnectionProbeUseCase,
)
from api.main import create_app
from api.ports import ApiRuntime, AuthenticatedOperator
from audit import (
    PlatformAuditAction,
    RawEventAudit,
)
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionTestStatus,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    EntityBatchPage,
    SyncMode,
    SyncRun,
    SyncRunStatus,
)
from energy_canonical import (
    CanonicalSyncEntityType,
    ConnectionCategory,
    Consumer,
    ConsumerType,
    MeterAsset,
)
from http_client import (
    DistributedOAuth2TokenManager,
    HttpAuthExpiredError,
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
)
from security import HmacSha256Signer, SsrfPolicy
from seedwork import (
    AuthorizationError,
    DomainError,
    ErrorCategory,
    InternalError,
    NotFoundError,
    Result,
)
from temporal import TemporalConnectionConfig
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
)

from ._fakes import FakeObjectStorage, InMemoryOpsStore, OidcTestHarness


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
                NotFoundError(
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

    async def list_runs_by_entity(
        self, connection_entity_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        matched = [r for r in self.runs.values() if r.connection_entity_id == connection_entity_id]
        return tuple(matched[offset : offset + limit])

    async def list_active_runs_by_entity(self, connection_entity_id: str) -> tuple[SyncRun, ...]:
        return tuple(
            r
            for r in self.runs.values()
            if r.connection_entity_id == connection_entity_id
            and r.status in {SyncRunStatus.QUEUED, SyncRunStatus.RUNNING}
        )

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

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                e
                for e in self.events
                if e.source_system == source_system and e.external_dedup_key == external_dedup_key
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
                    canonical_entity_type=CanonicalSyncEntityType.METER_ASSET.value,
                    primary_key="meter_serial",
                    description="Smart meter fleet",
                    fields=(DiscoveredEntityField("meter_serial", "string", False),),
                ),
                DiscoveredEntitySchema(
                    name="ServiceOrders",
                    canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER.value,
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
        self.triggered_strategies: list[str | None] = []
        self.canceled_workflows: list[str] = []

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

    async def trigger_connection_entity_sync(
        self,
        *,
        connection_id: str,
        connection_entity_id: str,
        trigger_type: str,
        correlation_id: str,
        sync_run_id: str | None = None,
        raw_event_audit_id: str | None = None,
        sync_strategy: str | None = None,
    ) -> Result[str, DomainError]:
        _ = (correlation_id, sync_run_id)
        self.triggered.append(
            (connection_id, connection_entity_id, trigger_type, raw_event_audit_id)
        )
        self.triggered_strategies.append(sync_strategy)
        return Result.ok(f"wf-sync-{connection_entity_id}")

    async def cancel_entity_sync(self, *, workflow_id: str) -> Result[None, DomainError]:
        self.canceled_workflows.append(workflow_id)
        return Result.ok(None)


class _FakeSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        val = self._secrets.get(secret_ref)
        if val is None:
            return Result.fail(
                NotFoundError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' not found",
                    remediation_hint="Configure secret",
                )
            )
        return Result.ok(val)


class _InMemoryWebhookEndpointRepo(WebhookEndpointRepositoryPort):
    def __init__(self) -> None:
        self.endpoints: dict[str, WebhookEndpoint] = {}
        self.routes: dict[str, WebhookEventRoute] = {}

    def _hydrate(self, ep: WebhookEndpoint) -> WebhookEndpoint:
        routes = tuple(
            sorted(
                (r for r in self.routes.values() if r.endpoint_id == ep.id),
                key=lambda r: (r.priority, r.event_pattern, r.id),
            )
        )
        return replace(ep, event_routes=routes)

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        return tuple(
            self._hydrate(ep)
            for ep in self.endpoints.values()
            if bound_connection_id is None or ep.bound_connection_id == bound_connection_id
        )

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        ep = self.endpoints.get(endpoint_id)
        return None if ep is None else self._hydrate(ep)

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        slug = endpoint_slug.strip().lower()
        for ep in self.endpoints.values():
            if ep.endpoint_slug == slug:
                return self._hydrate(ep)
        return None

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        self.endpoints[endpoint.id] = endpoint
        return Result.ok(self._hydrate(endpoint))

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.endpoints.pop(endpoint_id, None) is not None)

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        self.routes[route.id] = route
        return Result.ok(route)

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        existing = self.routes.get(route_id)
        if existing is None or existing.endpoint_id != endpoint_id:
            return Result.ok(False)
        del self.routes[route_id]
        return Result.ok(True)


@pytest.mark.unit
def test_connections_full_lifecycle_discover_schedule_sync_webhook() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    wh_repo = _InMemoryWebhookEndpointRepo()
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
            webhook_endpoint_repo=wh_repo,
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

    # 5. Select entities: MeterAssets (SCHEDULED 15m) + ServiceOrders (WEBHOOK via unified ingress)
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

    # Provision unified WebhookEndpoint + DATA event route bound to this connection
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

    # 6. Manual Sync Now
    sync_resp = client.post(
        f"/api/v1/connections/{conn_id}/entities/{meter_entity['id']}/sync",
        headers=op_headers,
    )
    assert sync_resp.status_code == 202
    assert sync_resp.json()["temporal_workflow_id"] == f"wf-sync-{meter_entity['id']}"

    # 7. Inbound HMAC-verified webhook via unified /api/v1/ingress/{endpoint_slug}
    wh_body = json.dumps(
        {
            "event_type": "service_order.updated",
            "records": [{"external_order_id": "SO-WH-1", "service_point_id": "SP-1"}],
        }
    ).encode("utf-8")
    # Invalid signature -> 401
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

    # Webhook error paths: missing headers, bad timestamp, non-webhook entity, oversized payload
    missing_hdr = client.post(
        "/api/v1/ingress/sap-isu-test",
        content=wh_body,
    )
    assert missing_hdr.status_code == 401

    bad_ts = client.post(
        "/api/v1/ingress/sap-isu-test",
        content=wh_body,
        headers={"X-Integrena-Timestamp": "not-an-int", "X-Integrena-Signature": "abc"},
    )
    assert bad_ts.status_code == 401

    wrong_mode_body = json.dumps({"event_type": "meter.updated", "records": []}).encode("utf-8")
    wrong_mode_sig = (
        HmacSha256Signer()
        .sign(
            secret=b"super-secret-signing-key",
            payload=wrong_mode_body,
            timestamp_unix=ts_now,
        )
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

    # Oversized webhook body (>2 MiB) -> 413 PAYLOAD_TOO_LARGE
    too_big = client.post(
        "/api/v1/ingress/sap-isu-test",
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
        connection_entity_sync_workflow_name="energy.ConnectionEntitySyncWorkflow",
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
        await adapter.trigger_connection_entity_sync(
            connection_id="c1",
            connection_entity_id="e1",
            trigger_type="MANUAL",
            correlation_id="corr-1",
        )
    ).is_err


class _InMemoryOAuth2TokenStore(OAuth2TokenStorePort):
    def __init__(self, initial: OAuth2TokenRecord | None = None) -> None:
        self._lock = asyncio.Lock()
        self.tokens: dict[str, OAuth2TokenRecord] = {}
        if initial is not None:
            self.tokens[initial.connection_id] = initial
        self.deleted_ids: list[str] = []

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        return self.tokens.get(connection_id)

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        async with self._lock:
            res = await refresher(self.tokens.get(connection_id))
            if res.is_ok:
                self.tokens[connection_id] = res.unwrap()
            return res

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        self.deleted_ids.append(connection_id)
        return Result.ok(self.tokens.pop(connection_id, None) is not None)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_update_connection_evicts_cached_oauth2_token_on_secret_change() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    repo = _InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-oauth-evict",
        name="SAP OAuth",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.internal/api",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_secret_v1",
        now_utc=now,
    ).unwrap()
    await repo.save_connection(spec)
    token_store = _InMemoryOAuth2TokenStore(
        OAuth2TokenRecord(
            connection_id=spec.id,
            access_token="cached-v1-token",
            expires_at_utc=now + timedelta(hours=1),
            updated_at_utc=now,
        )
    )
    operator = AuthenticatedOperator(
        subject="op-1",
        email="op@utility.local",
        actor_type=ActorType.HUMAN,
        org_unit_id="opco_root",
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
        ),
    )
    uc = UpdateConnectionUseCase(
        connection_repo=repo,
        ops_store=InMemoryOpsStore(),
        oauth2_token_store=token_store,
        clock=lambda: now,
    )

    name_only = await uc.execute(
        UpdateConnectionCommand(connection_id=spec.id, name="SAP OAuth Renamed"),
        operator=operator,
    )
    assert name_only.is_ok
    assert await token_store.get_token(spec.id) is not None
    assert token_store.deleted_ids == []

    rotated_secret = await uc.execute(
        UpdateConnectionCommand(connection_id=spec.id, secret_ref="sap_secret_v2"),
        operator=operator,
    )
    assert rotated_secret.is_ok
    assert await token_store.get_token(spec.id) is None
    assert token_store.deleted_ids == [spec.id]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_entities_does_not_rotate_oauth2_token_on_http_403() -> None:
    class _ForbiddenDiscovery:
        async def test_connection(
            self,
            endpoint_url: str,
            *,
            headers: Mapping[str, str] | None = None,
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("ok")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.fail(
                AuthorizationError(
                    code="DISCOVERY_AUTH_FAILED",
                    message="HTTP 403 Forbidden",
                    remediation_hint="Grant read scope.",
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
            _ = (endpoint_url, entity_name, cursor, headers)
            return Result.ok(EntityBatchPage(entity_name="MeterAssets", records=()))

    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    repo = _InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-oauth-403",
        name="SAP 403",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_oauth_json",
        now_utc=now,
    ).unwrap()
    await repo.save_connection(spec)
    token_store = _InMemoryOAuth2TokenStore(
        OAuth2TokenRecord(
            connection_id=spec.id,
            access_token="valid-tok-missing-scope",
            expires_at_utc=now + timedelta(hours=1),
            updated_at_utc=now,
        )
    )
    idp_calls = 0

    def _idp_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal idp_calls
        idp_calls += 1
        return httpx.Response(200, json={"access_token": "should-not-mint", "expires_in": 3600})

    secrets = _FakeSecretProvider(
        {
            "sap_oauth_json": json.dumps(
                {
                    "token_url": "http://127.0.0.1:9100/oauth/token",
                    "client_id": "cid",
                    "client_secret": "csec",
                }
            )
        }
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_idp_handler)) as idp_client:
        oauth2_mgr = DistributedOAuth2TokenManager(
            token_store=token_store,
            http_client=idp_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        res = await DiscoverConnectionEntitiesUseCase(
            connection_repo=repo,
            discovery_connector=_ForbiddenDiscovery(),
            secret_provider=secrets,
            oauth2_token_manager=oauth2_mgr,
        ).execute(spec.id)
        assert res.is_err
        assert res.unwrap_err().code == "DISCOVERY_AUTH_FAILED"
        assert idp_calls == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_test_connection_replays_once_after_oauth2_401_rotation() -> None:
    class _RotateOn401ProbeDiscovery:
        def __init__(self) -> None:
            self.seen_headers: list[str | None] = []

        async def test_connection(
            self,
            endpoint_url: str,
            *,
            headers: Mapping[str, str] | None = None,
        ) -> Result[str, DomainError]:
            _ = endpoint_url
            auth = (headers or {}).get("Authorization")
            self.seen_headers.append(auth)
            if auth == "Bearer revoked-tok":
                return Result.fail(
                    HttpAuthExpiredError(
                        code="HTTP_401",
                        message="Token revoked.",
                        remediation_hint="Refresh.",
                        status_code=401,
                    )
                )
            return Result.ok("HTTP 200 OK")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.ok(())

        async def fetch_entity_batch(
            self,
            endpoint_url: str,
            *,
            entity_name: str,
            cursor: str | None = None,
            headers: Mapping[str, str] | None = None,
        ) -> Result[EntityBatchPage, DomainError]:
            _ = (endpoint_url, entity_name, cursor, headers)
            return Result.ok(EntityBatchPage(entity_name="MeterAssets", records=()))

    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    repo = _InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-oauth-401-probe",
        name="SAP 401 Probe",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_oauth_json",
        now_utc=now,
    ).unwrap()
    await repo.save_connection(spec)
    token_store = _InMemoryOAuth2TokenStore(
        OAuth2TokenRecord(
            connection_id=spec.id,
            access_token="revoked-tok",
            expires_at_utc=now + timedelta(hours=1),
            updated_at_utc=now,
        )
    )

    def _idp_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "fresh-probe-tok", "expires_in": 3600})

    secrets = _FakeSecretProvider(
        {
            "sap_oauth_json": json.dumps(
                {
                    "token_url": "http://127.0.0.1:9100/oauth/token",
                    "client_id": "cid",
                    "client_secret": "csec",
                }
            )
        }
    )
    discovery = _RotateOn401ProbeDiscovery()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_idp_handler)) as idp_client:
        oauth2_mgr = DistributedOAuth2TokenManager(
            token_store=token_store,
            http_client=idp_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        res = await ConnectionProbeUseCase(
            connection_repo=repo,
            discovery_connector=discovery,
            secret_provider=secrets,
            oauth2_token_manager=oauth2_mgr,
            clock=lambda: now,
        ).execute(spec.id)
        assert res.is_ok
        assert res.unwrap().status is ConnectionTestStatus.HEALTHY
        assert discovery.seen_headers == ["Bearer revoked-tok", "Bearer fresh-probe-tok"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_connection_isolates_upstream_401_as_upstream_failure() -> None:
    class _Upstream401Discovery:
        async def test_connection(
            self,
            endpoint_url: str,
            *,
            headers: Mapping[str, str] | None = None,
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("ok")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.fail(
                HttpAuthExpiredError(
                    code="HTTP_401",
                    message="Remote ERP rejected API key.",
                    remediation_hint="Rotate ERP credential.",
                    status_code=401,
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
            _ = (endpoint_url, entity_name, cursor, headers)
            return Result.ok(EntityBatchPage(entity_name=entity_name, records=()))

    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    repo = _InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-static-401",
        name="SAP Static 401",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="sap_api_key",
        now_utc=now,
    ).unwrap()
    await repo.save_connection(spec)
    res = await DiscoverConnectionEntitiesUseCase(
        connection_repo=repo,
        discovery_connector=_Upstream401Discovery(),
        secret_provider=_FakeSecretProvider({"sap_api_key": "expired-key"}),
    ).execute(spec.id)
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.UPSTREAM_FAILURE
    assert err.code == "HTTP_401"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_connection_preserves_internal_error_without_downgrading() -> None:
    class _InternalFailureDiscovery:
        async def test_connection(
            self,
            endpoint_url: str,
            *,
            headers: Mapping[str, str] | None = None,
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("ok")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.fail(
                InternalError(
                    code="TOKEN_CIPHER_MISCONFIGURED",
                    message="Internal KDF invariant failure",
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
            _ = (endpoint_url, entity_name, cursor, headers)
            return Result.ok(EntityBatchPage(entity_name=entity_name, records=()))

    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    repo = _InMemoryConnectionRepo()
    spec = ConnectionSpec.create(
        slug="sap-internal-err",
        name="SAP Internal Error",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://127.0.0.1:9100/enterprise",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="sap_api_key",
        now_utc=now,
    ).unwrap()
    await repo.save_connection(spec)
    res = await DiscoverConnectionEntitiesUseCase(
        connection_repo=repo,
        discovery_connector=_InternalFailureDiscovery(),
        secret_provider=_FakeSecretProvider({"sap_api_key": "valid-key"}),
    ).execute(spec.id)
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.INTERNAL
    assert err.code == "TOKEN_CIPHER_MISCONFIGURED"


@pytest.mark.unit
def test_entity_sync_override_stop_clears_schedule() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    orchestrator = _FakeSyncOrchestrator()

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orchestrator,
            allow_http_endpoints=True,
        )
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
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    orchestrator = _FakeSyncOrchestrator()

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orchestrator,
            allow_http_endpoints=True,
        )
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
def test_data_endpoint_scopes_meter_assets_by_connection_id() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    m_sap = MeterAsset.create(
        meter_serial="MTR-SAP-001",
        iana_timezone="America/New_York",
        effective_from_utc=now,
        source_connection_id="ig_con_sap_1",
    ).unwrap()
    m_itron = MeterAsset.create(
        meter_serial="MTR-ITR-002",
        iana_timezone="America/Chicago",
        effective_from_utc=now,
        source_connection_id="ig_con_itron_2",
    ).unwrap()
    ops_store.meters[m_sap.meter_serial] = m_sap
    ops_store.meters[m_itron.meter_serial] = m_itron

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
        )
    )
    client = TestClient(app)
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}

    all_resp = client.get(
        "/api/v1/data/entities/meter_assets/records",
        headers=viewer_headers,
    )
    assert all_resp.status_code == 200
    assert all_resp.json()["total_count"] == 2

    scoped_resp = client.get(
        "/api/v1/data/entities/meter_assets/records",
        params={"connection_id": "ig_con_sap_1"},
        headers=viewer_headers,
    )
    assert scoped_resp.status_code == 200
    assert scoped_resp.json()["total_count"] == 1
    assert scoped_resp.json()["rows"][0]["meter_serial"] == "MTR-SAP-001"


@pytest.mark.unit
def test_webhook_spills_large_payload_to_claim_check() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    run_repo = _InMemorySyncRunRepo()
    raw_repo = _InMemoryRawEventRepo()
    orchestrator = _FakeSyncOrchestrator()
    storage = FakeObjectStorage()

    class _WebhookSecretProvider:
        def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
            if secret_ref == "wh_secret_ref":
                return Result.ok("test-webhook-signing-secret")
            return Result.fail(NotFoundError(code="SECRET_NOT_FOUND", message="missing"))

    conn = ConnectionSpec.create(
        slug="wh-large-conn",
        name="Large Webhook Conn",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.WEBHOOK,
        endpoint_url="http://localhost:9100/enterprise",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[conn.id] = conn
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    conn_repo.entities[entity.id] = entity
    wh_repo = _InMemoryWebhookEndpointRepo()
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
            ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orchestrator,
            raw_event_repo=raw_repo,
            webhook_endpoint_repo=wh_repo,
            object_storage=storage,
            secret_provider=_WebhookSecretProvider(),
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
        .sign(
            secret=b"test-webhook-signing-secret",
            payload=large_body,
            timestamp_unix=ts,
        )
        .unwrap()
    )
    resp = client.post(
        "/api/v1/ingress/wh-large-conn",
        content=large_body,
        headers={
            "X-Integrena-Signature": sig,
            "X-Integrena-Timestamp": str(ts),
        },
    )
    assert resp.status_code == 202
    assert len(storage.blobs) == 1
    spilled_uri = next(iter(storage.blobs.keys()))
    assert spilled_uri.startswith("bronze/ingress-wh-large-conn/")
    assert len(raw_repo.events) == 1
    saved_raw = raw_repo.events[0]
    assert saved_raw.request_payload_json is None
    assert saved_raw.bronze_uri == spilled_uri


@pytest.mark.unit
def test_connection_entity_records_endpoint_scopes_records_and_masks_pii() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    sap_conn = ConnectionSpec.create(
        slug="sap-conn-rec",
        name="SAP IS-U",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[sap_conn.id] = sap_conn
    consumer_ent = ConnectionEntityConfig.create(
        connection_id=sap_conn.id,
        source_entity_name="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
    ).unwrap()
    conn_repo.entities[consumer_ent.id] = consumer_ent

    c_sap = Consumer.create(
        account_number="ACCT-CONN-1",
        full_name="Elena Rostova",
        consumer_type=ConsumerType.RESIDENTIAL,
        email="elena@utility.test",
        source_connection_id=sap_conn.id,
    ).unwrap()
    c_other = Consumer.create(
        account_number="ACCT-OTHER-2",
        full_name="Marcus Vance",
        consumer_type=ConsumerType.COMMERCIAL,
        source_connection_id="ig_con_foreign",
    ).unwrap()
    ops_store.consumers[c_sap.account_number] = c_sap
    ops_store.consumers[c_other.account_number] = c_other

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
        )
    )
    client = TestClient(app)

    masked_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records",
        headers={"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"},
    )
    assert masked_resp.status_code == 200
    masked_body = masked_resp.json()
    assert masked_body["entity_key"] == "consumers"
    assert masked_body["total_count"] == 1
    assert masked_body["pii_masked"] is True
    assert masked_body["rows"][0]["account_number"] == "ACCT-CONN-1"
    assert masked_body["rows"][0]["full_name"] == "E*** R***"

    unmasked_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records",
        headers={"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"},
    )
    assert unmasked_resp.status_code == 200
    unmasked_body = unmasked_resp.json()
    assert unmasked_body["pii_masked"] is False
    assert unmasked_body["rows"][0]["full_name"] == "Elena Rostova"
    assert ops_store.audit_entries[-1].action == PlatformAuditAction.PII_RECORD_VIEW.value


@pytest.mark.unit
def test_connection_entity_record_detail_enforces_connection_ownership_and_audits_pii() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    sap_conn = ConnectionSpec.create(
        slug="sap-detail-rec",
        name="SAP IS-U Detail",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[sap_conn.id] = sap_conn
    consumer_ent = ConnectionEntityConfig.create(
        connection_id=sap_conn.id,
        source_entity_name="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
    ).unwrap()
    conn_repo.entities[consumer_ent.id] = consumer_ent

    c_sap = Consumer.create(
        account_number="ACCT-OWNED",
        full_name="Elena Rostova",
        consumer_type=ConsumerType.RESIDENTIAL,
        source_connection_id=sap_conn.id,
    ).unwrap()
    c_foreign = Consumer.create(
        account_number="ACCT-FOREIGN",
        full_name="Foreign User",
        consumer_type=ConsumerType.RESIDENTIAL,
        source_connection_id="ig_con_foreign",
    ).unwrap()
    ops_store.consumers[c_sap.account_number] = c_sap
    ops_store.consumers[c_foreign.account_number] = c_foreign

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
        )
    )
    client = TestClient(app)
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    own_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records/ACCT-OWNED",
        headers=admin_headers,
    )
    assert own_resp.status_code == 200
    assert own_resp.json()["pii_masked"] is False
    assert own_resp.json()["data"]["full_name"] == "Elena Rostova"
    assert ops_store.audit_entries[-1].action == PlatformAuditAction.PII_RECORD_VIEW.value

    foreign_resp = client.get(
        f"/api/v1/connections/{sap_conn.id}/entities/{consumer_ent.id}/records/ACCT-FOREIGN",
        headers=admin_headers,
    )
    assert foreign_resp.status_code == 404
    assert foreign_resp.json()["detail"]["code"] == "RECORD_NOT_FOUND"


@pytest.mark.unit
def test_connection_entity_records_rejects_mismatched_entity_ownership() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    conn_a = ConnectionSpec.create(
        slug="conn-a",
        name="Conn A",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/a",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_b = ConnectionSpec.create(
        slug="conn-b",
        name="Conn B",
        category=ConnectionCategory.GIS,
        vendor="esri_gis",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/b",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[conn_a.id] = conn_a
    conn_repo.connections[conn_b.id] = conn_b
    ent_b = ConnectionEntityConfig.create(
        connection_id=conn_b.id,
        source_entity_name="GridTopology",
        canonical_entity_type=CanonicalSyncEntityType.GRID_TOPOLOGY,
    ).unwrap()
    conn_repo.entities[ent_b.id] = ent_b

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
        )
    )
    client = TestClient(app)
    resp = client.get(
        f"/api/v1/connections/{conn_a.id}/entities/{ent_b.id}/records",
        headers={"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 404
    assert resp.json()["detail"]["code"] == "CONNECTION_ENTITY_NOT_FOUND"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_kafka_forbids_plaintext_when_allow_http_false() -> None:
    repo = _InMemoryConnectionRepo()
    kafka_conn = ConnectionSpec.create(
        slug="itron-kafka-plain",
        name="Itron Kafka Plain",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9092",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    repo.connections[kafka_conn.id] = kafka_conn

    res = await ConnectionProbeUseCase(
        connection_repo=repo,
        discovery_connector=None,
        allow_http_endpoints=False,
    ).execute(kafka_conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "PLAINTEXT_BROKER_FORBIDDEN"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_kafka_validates_sasl_secret_before_tcp_probe() -> None:
    repo = _InMemoryConnectionRepo()
    kafka_conn = ConnectionSpec.create(
        slug="itron-kafka-sasl",
        name="Itron Kafka SASL",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="missing_kafka_secret",
    ).unwrap()
    repo.connections[kafka_conn.id] = kafka_conn

    res = await ConnectionProbeUseCase(
        connection_repo=repo,
        discovery_connector=None,
        secret_provider=_FakeSecretProvider({}),
        allow_http_endpoints=False,
    ).execute(kafka_conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "CONNECTION_SECRET_MISSING"


@pytest.mark.unit
def test_connections_router_rejects_plaintext_kafka_create_update() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            allow_http_endpoints=False,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    bad_plain = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "prod-kafka-plain",
            "name": "Prod Kafka Plain",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "broker.utility.example:9092",
            "auth_type": "NONE",
        },
    )
    assert bad_plain.status_code == 422
    assert bad_plain.json()["detail"]["code"] == "PLAINTEXT_BROKER_FORBIDDEN"

    bad_mech = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "prod-kafka-mech",
            "name": "Prod Kafka Bad Mech",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "broker.utility.example:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
            "public_config_json": {"sasl_mechanism": "GSSAPI"},
        },
    )
    assert bad_mech.status_code == 422
    assert bad_mech.json()["detail"]["code"] == "INVALID_BROKER_CONFIG"

    good = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "prod-kafka-ok",
            "name": "Prod Kafka TLS",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "broker.utility.example:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
            "public_config_json": {"sasl_mechanism": "SCRAM-SHA-512"},
        },
    )
    assert good.status_code == 201
    conn_id = good.json()["id"]

    bad_patch = client.patch(
        f"/api/v1/connections/{conn_id}",
        headers=op_headers,
        json={"auth_type": "SASL_PLAINTEXT"},
    )
    assert bad_patch.status_code == 422
    assert bad_patch.json()["detail"]["code"] == "PLAINTEXT_BROKER_FORBIDDEN"


@pytest.mark.unit
def test_connections_router_kafka_test_persists_preflight_status(tmp_path: Path) -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    secrets = _FakeSecretProvider(
        {
            "oauth_ref": json.dumps(
                {
                    "mechanism": "OAUTHBEARER",
                    "token_url": "https://idp.example.com/oauth/token",
                    "client_id": "cli-1",
                    "client_secret": "sec-1",
                }
            )
        }
    )
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            secret_provider=secrets,
            oauth2_token_manager=None,
            allow_http_endpoints=False,
            mtls_dir=tmp_path,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    plain_conn = ConnectionSpec.create(
        slug="legacy-plain-kafka",
        name="Legacy Plain Kafka",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9092",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    plain_conn = replace(plain_conn, last_test_status=ConnectionTestStatus.HEALTHY)
    conn_repo.connections[plain_conn.id] = plain_conn

    resp_plain = client.post(f"/api/v1/connections/{plain_conn.id}/test", headers=op_headers)
    assert resp_plain.status_code == 422
    assert resp_plain.json()["detail"]["code"] == "PLAINTEXT_BROKER_FORBIDDEN"
    assert conn_repo.connections[plain_conn.id].last_test_status is ConnectionTestStatus.UNREACHABLE

    mtls_conn = ConnectionSpec.create(
        slug="missing-cert-kafka",
        name="Missing Cert Kafka",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="missing/client.crt",
    ).unwrap()
    conn_repo.connections[mtls_conn.id] = mtls_conn

    resp_mtls = client.post(f"/api/v1/connections/{mtls_conn.id}/test", headers=op_headers)
    assert resp_mtls.status_code == 503
    assert resp_mtls.json()["detail"]["code"] == "MTLS_BUNDLE_UNAVAILABLE"
    assert conn_repo.connections[mtls_conn.id].last_test_status is ConnectionTestStatus.CERT_ERROR

    oauth_conn = ConnectionSpec.create(
        slug="oauth-no-mgr-kafka",
        name="OAuth Kafka",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_ref",
        public_config_json={"sasl_mechanism": "OAUTHBEARER"},
    ).unwrap()
    conn_repo.connections[oauth_conn.id] = oauth_conn

    resp_oauth = client.post(f"/api/v1/connections/{oauth_conn.id}/test", headers=op_headers)
    assert resp_oauth.status_code == 503
    assert resp_oauth.json()["detail"]["code"] == "OAUTH2_TOKEN_MANAGER_UNAVAILABLE"
    assert conn_repo.connections[oauth_conn.id].last_test_status is ConnectionTestStatus.UNREACHABLE


@pytest.mark.unit
def test_connections_router_discover_unmapped_entity_rejected_on_save() -> None:
    class _UnmappedDiscovery:
        async def test_connection(
            self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("HTTP 200 OK")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.ok(
                (
                    DiscoveredEntitySchema(
                        name="CustomWidgets",
                        canonical_entity_type=None,
                        primary_key="widget_id",
                        fields=(DiscoveredEntityField("widget_id", "string", False),),
                    ),
                )
            )

        async def fetch_entity_batch(
            self,
            endpoint_url: str,
            *,
            entity_name: str,
            cursor: str | None = None,
            since_utc: str | None = None,
            limit: int = 1000,
            headers: Mapping[str, str] | None = None,
        ) -> Result[EntityBatchPage, DomainError]:
            _ = (endpoint_url, entity_name, cursor, since_utc, limit, headers)
            return Result.ok(
                EntityBatchPage(entity_name="CustomWidgets", records=(), next_cursor=None)
            )

    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    rest_conn = ConnectionSpec.create(
        slug="generic-erp",
        name="Generic ERP",
        category=ConnectionCategory.ERP,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://erp.utility.example/api",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[rest_conn.id] = rest_conn

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            discovery_connector=_UnmappedDiscovery(),
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    disc = client.post(f"/api/v1/connections/{rest_conn.id}/discover", headers=op_headers)
    assert disc.status_code == 200
    assert disc.json()["items"][0]["canonical_entity_type"] is None

    save_bad = client.put(
        f"/api/v1/connections/{rest_conn.id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "CustomWidgets",
                    "canonical_entity_type": None,
                    "sync_mode": "MANUAL",
                }
            ]
        },
    )
    assert save_bad.status_code == 422
    assert save_bad.json()["detail"]["code"] == "UNSUPPORTED_ENTITY"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cert_health_adapter_accepts_directory_mtls_cert_path(tmp_path: Path) -> None:
    sub = tmp_path / "hes-dir"
    sub.mkdir()
    (sub / "client.crt").write_text("not-a-pem", encoding="utf-8")
    conn_repo = _InMemoryConnectionRepo()
    conn = ConnectionSpec.create(
        slug="hes-dir-mtls",
        name="HES Dir mTLS",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="hes-dir",
    ).unwrap()
    conn_repo.connections[conn.id] = conn

    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=conn_repo, allowed_cert_root=tmp_path
    )
    items = await adapter.list_connection_health()
    assert len(items) == 1
    assert items[0].cert_status.value == "ERROR"
    assert items[0].detail is not None
    assert "not a regular file" not in items[0].detail
    assert "not found" not in items[0].detail.lower()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cert_health_adapter_blocks_symlink_escaped_directory(tmp_path: Path) -> None:
    allowed_dir = tmp_path / "mtls"
    allowed_dir.mkdir()
    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    (allowed_dir / "escape-dir").symlink_to(outside_dir)

    conn_repo = _InMemoryConnectionRepo()
    conn = ConnectionSpec.create(
        slug="hes-escape-dir",
        name="HES Escape Dir",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="escape-dir",
    ).unwrap()
    conn_repo.connections[conn.id] = conn

    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=conn_repo, allowed_cert_root=allowed_dir
    )
    items = await adapter.list_connection_health()
    assert len(items) == 1
    assert items[0].cert_status.value == "ERROR"
    assert items[0].detail is not None
    assert "allowed_cert_root" in items[0].detail


@pytest.mark.unit
def test_connections_router_enforces_ssrf_policy_allowed_hosts() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _InMemoryConnectionRepo()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            allow_http_endpoints=False,
            ssrf_policy=SsrfPolicy.from_cell_config(
                allow_http=False,
                allow_loopback=False,
                allow_private_ips=True,
                allowed_hosts=("allowed.utility.internal",),
            ),
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    denied = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "blocked-host",
            "name": "Blocked Host",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "other.utility.internal:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
        },
    )
    assert denied.status_code == 422
    assert denied.json()["detail"]["code"] == "SSRF_BLOCKED"

    allowed = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "allowed-host",
            "name": "Allowed Host",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "allowed.utility.internal:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
        },
    )
    assert allowed.status_code == 201


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_rest_mtls_preflight_persists_cert_error() -> None:
    repo = _InMemoryConnectionRepo()
    rest_conn = ConnectionSpec.create(
        slug="rest-mtls-missing",
        name="REST mTLS Missing",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.example/api",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="client.crt",
    ).unwrap()
    rest_conn = replace(rest_conn, last_test_status=ConnectionTestStatus.HEALTHY)
    repo.connections[rest_conn.id] = rest_conn

    res = await ConnectionProbeUseCase(
        connection_repo=repo,
        discovery_connector=_FakeDiscoveryConnector(),
        mtls_configured=False,
    ).execute(rest_conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "MTLS_BUNDLE_UNAVAILABLE"
    assert repo.connections[rest_conn.id].last_test_status is ConnectionTestStatus.CERT_ERROR


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_rejects_out_of_range_kafka_port() -> None:
    repo = _InMemoryConnectionRepo()
    bad_kafka = ConnectionSpec(
        id="ig_conn_bad_kport",
        slug="bad-kport",
        name="Bad KPort",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:99999",
        auth_type=ConnectionAuthType.NONE,
    )
    repo.connections[bad_kafka.id] = bad_kafka

    probe = ConnectionProbeUseCase(
        connection_repo=repo,
        discovery_connector=None,
        allow_http_endpoints=True,
    )
    k_res = await probe.execute(bad_kafka.id)
    assert k_res.is_ok
    assert k_res.unwrap().status is ConnectionTestStatus.UNREACHABLE
    assert "INVALID_KAFKA_PORT" in k_res.unwrap().detail


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_probe_rejects_out_of_range_sftp_port() -> None:
    repo = _InMemoryConnectionRepo()
    bad_sftp = ConnectionSpec(
        id="ig_conn_bad_sport",
        slug="bad-sport",
        name="Bad SPort",
        category=ConnectionCategory.GATEWAY.value,
        vendor="sftp",
        protocol=ConnectionProtocol.SFTP,
        endpoint_url="SFTP://files.utility.example:0/drops",
        auth_type=ConnectionAuthType.NONE,
    )
    repo.connections[bad_sftp.id] = bad_sftp

    probe = ConnectionProbeUseCase(
        connection_repo=repo,
        discovery_connector=None,
        allow_http_endpoints=True,
    )
    s_res = await probe.execute(bad_sftp.id)
    assert s_res.is_ok
    assert s_res.unwrap().status is ConnectionTestStatus.UNREACHABLE
    assert "INVALID_SFTP_PORT" in s_res.unwrap().detail
