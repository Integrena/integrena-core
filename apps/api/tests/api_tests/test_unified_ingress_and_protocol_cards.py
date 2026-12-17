"""API & Use-Case tests for Unified DATA+COMMAND Ingress Gateway and Protocol Connector Cards."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
    _ip_in_trusted_cidrs,
)
from api.main import create_app
from api.ports import (
    ApiRuntime,
    ConnectionSyncOrchestratorPort,
    IngressTemporalDispatcherPort,
)
from audit import (
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
)
from energy_canonical import (
    CanonicalSyncEntityType,
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DeviceCommandType,
)
from secret_store import SecretProviderPort
from seedwork import DomainError, JsonDict, NotFoundError, Result
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
)

from ._fakes import InMemoryOpsStore, OidcTestHarness


class _MemSecretProvider(SecretProviderPort):
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = dict(secrets)

    def get_secret(self, key: str) -> Result[str, DomainError]:
        if key not in self._secrets:
            return Result.fail(
                NotFoundError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{key}' missing",
                    remediation_hint="Provide key.",
                )
            )
        return Result.ok(self._secrets[key])


class _MemWebhookRepo(WebhookEndpointRepositoryPort):
    def __init__(self) -> None:
        self.endpoints: dict[str, WebhookEndpoint] = {}
        self.routes: dict[str, WebhookEventRoute] = {}

    def _hydrate(self, ep: WebhookEndpoint) -> WebhookEndpoint:
        ep_routes = tuple(
            sorted(
                (r for r in self.routes.values() if r.endpoint_id == ep.id),
                key=lambda r: (r.priority, r.event_pattern, r.id),
            )
        )
        return replace(ep, event_routes=ep_routes)

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        items = [
            self._hydrate(ep)
            for ep in self.endpoints.values()
            if bound_connection_id is None or ep.bound_connection_id == bound_connection_id
        ]
        return tuple(sorted(items, key=lambda e: e.endpoint_slug))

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
        existed = endpoint_id in self.endpoints
        self.endpoints.pop(endpoint_id, None)
        self.routes = {k: v for k, v in self.routes.items() if v.endpoint_id != endpoint_id}
        return Result.ok(existed)

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        self.routes[route.id] = route
        return Result.ok(route)

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        existing = self.routes.get(route_id)
        if existing is None or existing.endpoint_id != endpoint_id:
            return Result.ok(False)
        del self.routes[route_id]
        return Result.ok(True)


class _MemRawEventRepo(RawEventAuditRepositoryPort):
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
        self.events = [e for e in self.events if e.id != event.id]
        self.events.append(event)
        return Result.ok(event)


class _MemConnRepo(ConnectionRepositoryPort):
    def __init__(self) -> None:
        self.conns: dict[str, ConnectionSpec] = {}
        self.entities: dict[str, ConnectionEntityConfig] = {}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self.conns.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self.conns.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self.conns.values() if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self.conns[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.conns.pop(connection_id, None) is not None)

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
        ent = self.entities[entity_id]
        updated = replace(
            ent,
            checkpoint_cursor=checkpoint_cursor,
            total_records_synced=ent.total_records_synced + records_synced_delta,
            last_synced_at_utc=synced_at_utc,
        )
        self.entities[entity_id] = updated
        return Result.ok(updated)

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.entities.pop(entity_id, None) is not None)


class _MemSyncRunRepo(SyncRunRepositoryPort):
    def __init__(self) -> None:
        self.runs: dict[str, SyncRun] = {}

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs[run.id] = run
        return Result.ok(run)

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def list_runs_by_connection(
        self, connection_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = (connection_id, limit, offset)
        return tuple(self.runs.values())

    async def list_runs_by_entity(
        self, connection_entity_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = (limit, offset)
        return tuple(
            r for r in self.runs.values() if r.connection_entity_id == connection_entity_id
        )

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


class _FakeSyncOrchestrator(ConnectionSyncOrchestratorPort):
    def __init__(self) -> None:
        self.triggered: list[tuple[str, str, str | None]] = []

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
        _ = (trigger_type, correlation_id, sync_strategy)
        self.triggered.append((connection_id, connection_entity_id, raw_event_audit_id))
        return Result.ok(f"sync-wf-{sync_run_id or connection_entity_id}")

    async def upsert_sync_schedule(
        self,
        *,
        schedule_id: str,
        connection_id: str,
        connection_entity_id: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]:
        _ = (schedule_id, connection_id, connection_entity_id, schedule_interval)
        return Result.ok("sched-1")

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        _ = schedule_id
        return Result.ok(None)

    async def cancel_entity_sync(self, *, workflow_id: str) -> Result[None, DomainError]:
        _ = workflow_id
        return Result.ok(None)


class _FakeIngressDispatcher(IngressTemporalDispatcherPort):
    def __init__(self, *, signal_delivered: bool = True) -> None:
        self.started: list[tuple[str, str, JsonDict]] = []
        self.signaled: list[tuple[str, str, JsonDict]] = []
        self.signal_delivered = signal_delivered

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]:
        _ = task_queue
        self.started.append((workflow_type, workflow_id, payload))
        return Result.ok(workflow_id)

    async def signal_command_workflow(
        self,
        *,
        workflow_id: str,
        signal_name: str,
        payload: JsonDict,
    ) -> Result[bool, DomainError]:
        self.signaled.append((workflow_id, signal_name, payload))
        return Result.ok(self.signal_delivered)


class _MemDeviceCommandRepo(DeviceCommandRepositoryPort):
    def __init__(self) -> None:
        self.batches: dict[str, DeviceCommandBatch] = {}
        self.commands: dict[str, DeviceCommand] = {}

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return self.batches.get(batch_id)

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        return tuple(self.batches[bid] for bid in batch_ids if bid in self.batches)

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        return next(
            (
                b
                for b in self.batches.values()
                if b.source_system == source_system and b.external_batch_id == external_batch_id
            ),
            None,
        )

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        return next(
            (b for b in self.batches.values() if b.temporal_workflow_id == temporal_workflow_id),
            None,
        )

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        self.batches[batch.id] = batch
        return Result.ok(batch)

    async def create_batch_with_commands(
        self,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]:
        self.batches[batch.id] = batch
        for c in commands:
            self.commands[c.id] = c
        return Result.ok((batch, tuple(commands)))

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        for c in commands:
            self.commands[c.id] = c
        return Result.ok(tuple(commands))

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return self.commands.get(command_id)

    async def get_commands_by_ids(self, command_ids: Sequence[str]) -> tuple[DeviceCommand, ...]:
        return tuple(self.commands[cid] for cid in command_ids if cid in self.commands)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        return next(
            (
                c
                for c in self.commands.values()
                if c.hes_vendor == hes_vendor and c.hes_command_id == hes_command_id
            ),
            None,
        )

    async def list_commands_by_batch(
        self, batch_id: str, *, limit: int = 5000, offset: int = 0
    ) -> tuple[DeviceCommand, ...]:
        _ = (limit, offset)
        return tuple(c for c in self.commands.values() if c.batch_id == batch_id)

    async def list_commands_by_batch_and_status(
        self,
        batch_id: str,
        statuses: Sequence[DeviceCommandStatus],
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        allowed = set(statuses)
        rows = [c for c in self.commands.values() if c.batch_id == batch_id and c.status in allowed]
        return tuple(rows[offset : offset + limit])

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]:
        rows = [
            c
            for c in self.commands.values()
            if c.batch_id == batch_id
            and c.hes_vendor == hes_vendor
            and c.hes_connection_id == hes_connection_id
            and c.status in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW)
        ]
        return tuple(rows[:limit])

    async def list_commands_by_batch_and_accounts(
        self, batch_id: str, account_numbers: Sequence[str]
    ) -> tuple[DeviceCommand, ...]:
        accts = set(account_numbers)
        return tuple(
            c
            for c in self.commands.values()
            if c.batch_id == batch_id and c.account_number in accts and not c.is_terminal
        )

    async def count_commands_by_status(self, batch_id: str) -> Mapping[DeviceCommandStatus, int]:
        counts: dict[DeviceCommandStatus, int] = {}
        for c in self.commands.values():
            if c.batch_id == batch_id:
                counts[c.status] = counts.get(c.status, 0) + 1
        return counts

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        return tuple(
            c
            for c in self.commands.values()
            if c.account_number == account_number and not c.is_terminal
        )


def _sign_hmac(secret: str, raw_body: bytes, ts: int) -> str:
    msg = f"{ts}.".encode() + raw_body
    return "sha256=" + hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()


@pytest.mark.unit
def test_connector_catalog_exposes_kafka_sftp_and_webhook_protocol_cards() -> None:
    oidc = OidcTestHarness()
    conn_repo = _MemConnRepo()
    ops_store = InMemoryOpsStore()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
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
async def test_unified_ingress_multiplexes_data_and_command_with_secret_rotation_and_late_callback() -> (
    None
):
    wh_repo = _MemWebhookRepo()
    raw_repo = _MemRawEventRepo()
    conn_repo = _MemConnRepo()
    run_repo = _MemSyncRunRepo()
    sync_orch = _FakeSyncOrchestrator()
    dispatcher = _FakeIngressDispatcher(signal_delivered=True)
    cmd_repo = _MemDeviceCommandRepo()
    secrets = _MemSecretProvider({"mdm_v1": "secret-old", "mdm_v2": "secret-new"})

    conn = ConnectionSpec.create(
        slug="oracle-mdm",
        name="Oracle MDM",
        category=ConnectionCategory.MDM,
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://mdm.utility.internal",
    ).unwrap()
    await conn_repo.save_connection(conn)
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Meters",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    await conn_repo.save_entity(entity)

    ep = WebhookEndpoint.create(
        endpoint_slug="oracle-mdm",
        name="Oracle MDM Gateway",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="mdm_v1",
        bound_connection_id=conn.id,
    ).unwrap()
    ep = ep.rotate_secret("mdm_v2").unwrap()
    await wh_repo.save_endpoint(ep)

    data_route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="meter.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=entity.id,
        priority=10,
    ).unwrap()
    cmd_route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="meter.remote_disconnect",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
        priority=10,
    ).unwrap()
    sig_route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="hes.command.result",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="hes_command_result",
        correlation_key_path="command_id",
        priority=10,
    ).unwrap()
    await wh_repo.save_route(data_route)
    await wh_repo.save_route(cmd_route)
    await wh_repo.save_route(sig_route)

    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="BATCH-99",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd:oracle-mdm:BATCH-99",
    ).unwrap()
    await cmd_repo.save_batch(batch)
    dev_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-1",
            meter_serial="MTR-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="oracle_mdm",
            hes_connection_id=conn.id,
            hes_transport=CommandTransport.WEBHOOK,
            hes_device_id="DEV-1",
            hes_command_id="HES-EXT-1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    await cmd_repo.save_commands((dev_cmd,))

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            webhook_endpoint_repo=wh_repo,
            raw_event_repo=raw_repo,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=sync_orch,
            ingress_dispatcher=dispatcher,
            device_command_repo=cmd_repo,
            secret_provider=secrets,
        )
    )
    client = TestClient(app)
    ts = int(now.timestamp())

    # 1. COMMAND START_WORKFLOW verified with secondary (rotated) secret -> zero-downtime rotation!
    cmd_body = json.dumps({"external_batch_id": "BATCH-100", "meters": ["MTR-1", "MTR-2"]}).encode()
    res_cmd = client.post(
        "/api/v1/ingress/oracle-mdm",
        content=cmd_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "meter.remote_disconnect",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-old", cmd_body, ts),
        },
    )
    assert res_cmd.status_code == 202
    assert res_cmd.json()["payload_semantic"] == "COMMAND"
    expected_hash = hashlib.sha256(f"{cmd_route.id}:BATCH-100".encode()).hexdigest()[:32]
    assert res_cmd.json()["workflow_id"] == f"cmd:oracle-mdm:{expected_hash}"
    assert len(dispatcher.started) == 1
    assert dispatcher.started[0][0] == "energy.RemoteDisconnectBatchWorkflow"

    # 2. DATA SYNC_ENTITY verified with primary secret -> starts ConnectionEntitySyncWorkflow
    data_body = json.dumps(
        {"event_type": "meter.updated", "records": [{"meter_serial": "MTR-1"}]}
    ).encode()
    res_data = client.post(
        "/api/v1/ingress/oracle-mdm",
        content=data_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-new", data_body, ts),
        },
    )
    assert res_data.status_code == 202
    assert res_data.json()["payload_semantic"] == "DATA"
    assert res_data.json()["records_accepted"] == 1
    assert len(sync_orch.triggered) == 1

    # 3. COMMAND SIGNAL_WORKFLOW when workflow is closed -> audits late_callback_json safely!
    dispatcher.signal_delivered = False
    sig_body = json.dumps({"command_id": dev_cmd.id, "status": "SUCCEEDED"}).encode()
    res_sig = client.post(
        "/api/v1/ingress/oracle-mdm?event=hes.command.result",
        content=sig_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-new", sig_body, ts),
        },
    )
    assert res_sig.status_code == 202
    assert res_sig.json()["late_callback_recorded"] is True
    updated_cmd = await cmd_repo.get_command_by_id(dev_cmd.id)
    assert updated_cmd is not None and updated_cmd.late_callback_json is not None

    # 4. Unmapped event still audited in raw_event_audit with REJECTED_UNMAPPED_ROUTE and returns 422!
    unmapped_body = json.dumps({"event_type": "unknown.event.xyz"}).encode()
    res_unmapped = client.post(
        "/api/v1/ingress/oracle-mdm",
        content=unmapped_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-new", unmapped_body, ts),
        },
    )
    assert res_unmapped.status_code == 422
    assert any(e.status is RawEventStatus.REJECTED_UNMAPPED_ROUTE for e in raw_repo.events)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ingress_security_blocks_mtls_spoofing_signal_injection_and_route_idor() -> None:
    wh_repo = _MemWebhookRepo()
    raw_repo = _MemRawEventRepo()
    conn_repo = _MemConnRepo()
    cmd_repo = _MemDeviceCommandRepo()
    ops_store = InMemoryOpsStore()
    dispatcher = _FakeIngressDispatcher(signal_delivered=True)
    secrets = _MemSecretProvider({"hes_sec": "secret-hes"})

    hes_conn = ConnectionSpec.create(
        slug="landis-gyr-hes",
        name="Landis+Gyr HES",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.internal",
    ).unwrap()
    await conn_repo.save_connection(hes_conn)

    # 1. mTLS endpoint bound to a strict subject DN allowlist
    ep_mtls = WebhookEndpoint.create(
        endpoint_slug="mtls-mdm",
        name="mTLS MDM",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=mdm.utility.internal",
    ).unwrap()
    await wh_repo.save_endpoint(ep_mtls)
    r_mtls = WebhookEventRoute.create(
        endpoint_id=ep_mtls.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
    ).unwrap()
    await wh_repo.save_route(r_mtls)

    # 2. HES HMAC endpoint whose slug ('landis-gyr-hes') differs from bound_connection.vendor ('landis_gyr')
    ep_hes = WebhookEndpoint.create(
        endpoint_slug="landis-gyr-hes",
        name="Landis+Gyr Callback",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="hes_sec",
        bound_connection_id=hes_conn.id,
    ).unwrap()
    await wh_repo.save_endpoint(ep_hes)
    r_hes = WebhookEventRoute.create(
        endpoint_id=ep_hes.id,
        event_pattern="hes.command.result",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="hes_command_result",
        correlation_key_path="hes_command_id",
    ).unwrap()
    await wh_repo.save_route(r_hes)

    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="B-HES-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd:oracle-mdm:B-HES-1",
    ).unwrap()
    await cmd_repo.save_batch(batch)
    dev_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-HES-1",
            meter_serial="MTR-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=hes_conn.id,
            hes_transport=CommandTransport.REST,
            hes_device_id="LG-DEV-1",
            hes_command_id="LG-CMD-42",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    await cmd_repo.save_commands((dev_cmd,))

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            webhook_endpoint_repo=wh_repo,
            raw_event_repo=raw_repo,
            connection_repo=conn_repo,
            ingress_dispatcher=dispatcher,
            device_command_repo=cmd_repo,
            secret_provider=secrets,
            trusted_proxy_cidrs=(),  # No trusted proxy -> mTLS headers MUST fail closed!
        )
    )
    client = TestClient(app)
    ts = int(now.timestamp())

    # P0-1: Forged X-Client-Cert-Subject without trusted proxy must return 401
    spoof_res = client.post(
        "/api/v1/ingress/mtls-mdm",
        content=b'{"external_batch_id":"X"}',
        headers={
            "Content-Type": "application/json",
            "X-SSL-Client-Verify": "SUCCESS",
            "X-Client-Cert-Subject": "CN=mdm.utility.internal",
        },
    )
    assert spoof_res.status_code == 401
    assert spoof_res.json()["detail"]["code"] == "UNTRUSTED_MTLS_PROXY"

    # P0-4a: Arbitrary workflow_id injection on unmatched correlation key must return 404 (never signal!)
    inject_body = json.dumps(
        {"hes_command_id": "UNKNOWN-999", "workflow_id": "sensitive-admin-workflow"}
    ).encode()
    inject_res = client.post(
        "/api/v1/ingress/landis-gyr-hes",
        content=inject_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-hes", inject_body, ts),
        },
    )
    assert inject_res.status_code == 404
    assert inject_res.json()["detail"]["code"] == "SIGNAL_TARGET_NOT_FOUND"
    assert len(dispatcher.signaled) == 0

    # P0-4b: Valid HES callback resolves hes_vendor='landis_gyr' from bound_connection despite slug='landis-gyr-hes'
    ok_body = json.dumps({"hes_command_id": "LG-CMD-42", "status": "SUCCEEDED"}).encode()
    ok_res = client.post(
        "/api/v1/ingress/landis-gyr-hes",
        content=ok_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-hes", ok_body, ts),
        },
    )
    assert ok_res.status_code == 202
    assert ok_res.json()["workflow_id"] == "cmd:oracle-mdm:B-HES-1"
    assert len(dispatcher.signaled) == 1

    # P1-8: Exact same HMAC replay within window returns 409 DUPLICATE_WEBHOOK_DELIVERY
    replay_res = client.post(
        "/api/v1/ingress/landis-gyr-hes",
        content=ok_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-hes", ok_body, ts),
        },
    )
    assert replay_res.status_code == 409
    assert replay_res.json()["detail"]["code"] == "DUPLICATE_WEBHOOK_DELIVERY"

    # P0-5: Cross-endpoint route deletion IDOR (deleting ep_hes's route via ep_mtls path) must return 404!
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    idor_res = client.delete(
        f"/api/v1/webhook-endpoints/{ep_mtls.id}/routes/{r_hes.id}",
        headers=op_headers,
    )
    assert idor_res.status_code == 404
    assert r_hes.id in wh_repo.routes


@pytest.mark.unit
@pytest.mark.asyncio
async def test_hmac_replay_rejected_when_unsigned_headers_vary() -> None:
    wh_repo = _MemWebhookRepo()
    raw_repo = _MemRawEventRepo()
    conn_repo = _MemConnRepo()
    dispatcher = _FakeIngressDispatcher(signal_delivered=True)
    secrets = _MemSecretProvider({"sec_1": "hmac-secret-key"})

    ep = WebhookEndpoint.create(
        endpoint_slug="mdm-replay-test",
        name="MDM Replay Test",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_1",
    ).unwrap()
    await wh_repo.save_endpoint(ep)
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
        priority=10,
    ).unwrap()
    await wh_repo.save_route(route)

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=InMemoryOpsStore(),
            webhook_endpoint_repo=wh_repo,
            raw_event_repo=raw_repo,
            connection_repo=conn_repo,
            ingress_dispatcher=dispatcher,
            secret_provider=secrets,
        )
    )
    client = TestClient(app)
    ts = int(datetime.now(UTC).timestamp())
    body = json.dumps({"external_batch_id": "BATCH-REPLAY-1"}).encode()
    sig = _sign_hmac("hmac-secret-key", body, ts)

    first = client.post(
        "/api/v1/ingress/mdm-replay-test",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "meter.remote_disconnect",
            "X-Idempotency-Key": "idem-1",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sig,
        },
    )
    assert first.status_code == 202

    replay_varied = client.post(
        "/api/v1/ingress/mdm-replay-test",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "different.unsigned.event",
            "X-Idempotency-Key": "idem-2-forged",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sig,
        },
    )
    assert replay_varied.status_code == 409
    assert replay_varied.json()["detail"]["code"] == "DUPLICATE_WEBHOOK_DELIVERY"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_signal_workflow_blocks_cross_connection_idor_and_enforces_claim_check() -> None:
    wh_repo = _MemWebhookRepo()
    raw_repo = _MemRawEventRepo()
    conn_repo = _MemConnRepo()
    cmd_repo = _MemDeviceCommandRepo()
    dispatcher = _FakeIngressDispatcher(signal_delivered=True)
    secrets = _MemSecretProvider({"hes_a_sec": "secret-a", "hes_b_sec": "secret-b"})

    conn_a = ConnectionSpec.create(
        slug="hes-vendor-a",
        name="HES A",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes-a.utility.internal",
    ).unwrap()
    conn_b = ConnectionSpec.create(
        slug="hes-vendor-b",
        name="HES B",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes-b.utility.internal",
    ).unwrap()
    await conn_repo.save_connection(conn_a)
    await conn_repo.save_connection(conn_b)

    ep_a = WebhookEndpoint.create(
        endpoint_slug="hes-a-ep",
        name="HES A Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="hes_a_sec",
        bound_connection_id=conn_a.id,
    ).unwrap()
    ep_b = WebhookEndpoint.create(
        endpoint_slug="hes-b-ep",
        name="HES B Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="hes_b_sec",
        bound_connection_id=conn_b.id,
    ).unwrap()
    await wh_repo.save_endpoint(ep_a)
    await wh_repo.save_endpoint(ep_b)
    for ep in (ep_a, ep_b):
        await wh_repo.save_route(
            WebhookEventRoute.create(
                endpoint_id=ep.id,
                event_pattern="hes.command.result",
                payload_semantic=PayloadSemantic.COMMAND,
                dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
                target_ref="hes_command_result",
                correlation_key_path="command_id",
                priority=10,
            ).unwrap()
        )

    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="BATCH-IDOR",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd:mdm:BATCH-IDOR",
    ).unwrap()
    await cmd_repo.save_batch(batch)
    cmd_owned_by_a = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-A-1",
            meter_serial="MTR-A-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=conn_a.id,
            hes_transport=CommandTransport.REST,
            hes_device_id="DEV-A",
            hes_command_id="HES-A-CMD-1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    await cmd_repo.save_commands((cmd_owned_by_a,))

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=InMemoryOpsStore(),
            webhook_endpoint_repo=wh_repo,
            raw_event_repo=raw_repo,
            connection_repo=conn_repo,
            ingress_dispatcher=dispatcher,
            device_command_repo=cmd_repo,
            secret_provider=secrets,
        )
    )
    client = TestClient(app)
    ts = int(now.timestamp())
    body = json.dumps(
        {"command_id": cmd_owned_by_a.id, "status": "SUCCEEDED", "pii_note": "sensitive"}
    ).encode()

    # Cross-connection IDOR from HES B must fail closed (404)
    idor_resp = client.post(
        "/api/v1/ingress/hes-b-ep",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-b", body, ts),
        },
    )
    assert idor_resp.status_code == 404
    assert len(dispatcher.signaled) == 0

    # Legitimate HES A callback succeeds with Claim-Check payload ONLY (no raw 'body' key)
    legit_resp = client.post(
        "/api/v1/ingress/hes-a-ep",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": _sign_hmac("secret-a", body, ts),
        },
    )
    assert legit_resp.status_code == 202
    assert len(dispatcher.signaled) == 1
    signal_payload = dispatcher.signaled[0][2]
    assert "body" not in signal_payload
    assert "raw_event_id" in signal_payload


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_route_rejects_non_allowlisted_start_workflow() -> None:
    wh_repo = _MemWebhookRepo()
    ep = WebhookEndpoint.create(
        endpoint_slug="cmd-allowlist-ep",
        name="Allowlist Test",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_1",
    ).unwrap()
    await wh_repo.save_endpoint(ep)

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=InMemoryOpsStore(),
            webhook_endpoint_repo=wh_repo,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    resp = client.post(
        f"/api/v1/webhook-endpoints/{ep.id}/routes",
        headers=op_headers,
        json={
            "event_pattern": "evil.replay",
            "payload_semantic": "COMMAND",
            "dispatch_mode": "START_WORKFLOW",
            "target_ref": "energy.ReplayWorkflow",
            "priority": 10,
        },
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "WORKFLOW_NOT_WEBHOOK_TRIGGERABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_endpoints_crud_auth_strategies_and_account_signal_fanout() -> None:
    wh_repo = _MemWebhookRepo()
    raw_repo = _MemRawEventRepo()
    conn_repo = _MemConnRepo()
    run_repo = _MemSyncRunRepo()
    cmd_repo = _MemDeviceCommandRepo()
    ops_store = InMemoryOpsStore()
    dispatcher = _FakeIngressDispatcher(signal_delivered=True)
    secrets = _MemSecretProvider(
        {
            "api_key_sec": "secret-api-key-1",
            "bearer_sec": "secret-bearer-tok-1",
            "hmac_sec_v1": "hmac-v1",
            "hmac_sec_v2": "hmac-v2",
        }
    )

    conn = ConnectionSpec.create(
        slug="cis-billing",
        name="CIS Billing",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://cis.utility.internal",
    ).unwrap()
    other_conn = ConnectionSpec.create(
        slug="other-erp",
        name="Other ERP",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://other.utility.internal",
    ).unwrap()
    await conn_repo.save_connection(conn)
    await conn_repo.save_connection(other_conn)
    other_entity = ConnectionEntityConfig.create(
        connection_id=other_conn.id,
        source_entity_name="OtherOrders",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER,
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    await conn_repo.save_entity(other_entity)

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            webhook_endpoint_repo=wh_repo,
            raw_event_repo=raw_repo,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            ingress_dispatcher=dispatcher,
            device_command_repo=cmd_repo,
            secret_provider=secrets,
            trusted_proxy_cidrs=("10.0.0.0/8", "127.0.0.1/32"),
            allow_http_endpoints=True,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    # Create endpoint + duplicate slug 409
    ep_create = client.post(
        "/api/v1/webhook-endpoints",
        headers=op_headers,
        json={
            "endpoint_slug": "cis-events",
            "name": "CIS Payment Gateway",
            "verification_strategy": "SHARED_HEADER_SECRET",
            "primary_secret_ref": "api_key_sec",
            "bound_connection_id": conn.id,
        },
    )
    assert ep_create.status_code == 201
    ep_id = ep_create.json()["id"]

    dup_ep = client.post(
        "/api/v1/webhook-endpoints",
        headers=op_headers,
        json={
            "endpoint_slug": "cis-events",
            "name": "Duplicate",
            "verification_strategy": "SHARED_HEADER_SECRET",
            "primary_secret_ref": "api_key_sec",
        },
    )
    assert dup_ep.status_code == 409

    # List endpoints
    listed_eps = client.get("/api/v1/webhook-endpoints", headers=op_headers)
    assert listed_eps.status_code == 200
    assert len(listed_eps.json()["items"]) == 1
    assert listed_eps.json()["items"][0]["id"] == ep_id

    # SYNC_ENTITY cross-connection mismatch rejected (422)
    bad_ent_route = client.post(
        f"/api/v1/webhook-endpoints/{ep_id}/routes",
        headers=op_headers,
        json={
            "event_pattern": "order.updated",
            "payload_semantic": "DATA",
            "dispatch_mode": "SYNC_ENTITY",
            "target_ref": other_entity.id,
            "priority": 10,
        },
    )
    assert bad_ent_route.status_code == 422
    assert bad_ent_route.json()["detail"]["code"] == "ROUTE_ENTITY_CONNECTION_MISMATCH"

    # Add account-scoped payment signal route
    pay_route_resp = client.post(
        f"/api/v1/webhook-endpoints/{ep_id}/routes",
        headers=op_headers,
        json={
            "event_pattern": "payment.received",
            "payload_semantic": "COMMAND",
            "dispatch_mode": "SIGNAL_WORKFLOW",
            "target_ref": "payment_received",
            "correlation_key_path": "account_number",
            "priority": 10,
        },
    )
    assert pay_route_resp.status_code == 201
    pay_route_id = pay_route_resp.json()["id"]

    # Seed active command for account fan-out
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="BATCH-PAY-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd:mdm:pay-1",
    ).unwrap()
    await cmd_repo.save_batch(batch)
    pay_cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-PAY-1",
        meter_serial="MTR-PAY-1",
        account_number="ACC-PAY-777",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    await cmd_repo.save_commands((pay_cmd,))

    # API_KEY auth rejection (missing/wrong key) -> 401
    assert (
        client.post(
            "/api/v1/ingress/cis-events",
            content=b'{"account_number":"ACC-PAY-777"}',
            headers={"Content-Type": "application/json", "X-Event-Type": "payment.received"},
        ).status_code
        == 401
    )
    # Valid API_KEY triggers account-scoped signal fan-out + explicit Idempotency-Key dedup
    pay_body = b'{"account_number":"ACC-PAY-777","amount":120.5}'
    ok_pay = client.post(
        "/api/v1/ingress/cis-events",
        content=pay_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "payment.received",
            "X-API-Key": "secret-api-key-1",
            "X-Idempotency-Key": "pay-idem-1",
        },
    )
    assert ok_pay.status_code == 202
    assert len(dispatcher.signaled) == 1
    dup_pay = client.post(
        "/api/v1/ingress/cis-events",
        content=pay_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "payment.received",
            "X-API-Key": "secret-api-key-1",
            "X-Idempotency-Key": "pay-idem-1",
        },
    )
    assert dup_pay.status_code == 409

    # PUT endpoint -> switch to BEARER_TOKEN, test valid & invalid Bearer
    patch_bearer = client.put(
        f"/api/v1/webhook-endpoints/{ep_id}",
        headers=op_headers,
        json={
            "name": "CIS Bearer Gateway",
            "verification_strategy": "BEARER_TOKEN",
            "primary_secret_ref": "bearer_sec",
        },
    )
    assert patch_bearer.status_code == 200
    assert (
        client.post(
            "/api/v1/ingress/cis-events",
            content=b'{"account_number":"ACC-PAY-777"}',
            headers={
                "Content-Type": "application/json",
                "X-Event-Type": "payment.received",
                "Authorization": "Bearer wrong-tok",
            },
        ).status_code
        == 401
    )
    assert (
        client.post(
            "/api/v1/ingress/cis-events",
            content=b'{"account_number":"ACC-PAY-777"}',
            headers={
                "Content-Type": "application/json",
                "X-Event-Type": "payment.received",
                "Authorization": "Bearer secret-bearer-tok-1",
            },
        ).status_code
        == 202
    )

    # Rotate secret on Bearer endpoint
    rot_resp = client.post(
        f"/api/v1/webhook-endpoints/{ep_id}/rotate-secret",
        headers=op_headers,
        json={"new_primary_secret_ref": "hmac_sec_v2", "reason": "Quarterly key rotation"},
    )
    assert rot_resp.status_code == 200
    assert rot_resp.json()["secondary_secret_ref"] == "bearer_sec"

    # Deactivate endpoint -> ingress rejected 409
    deact = client.put(
        f"/api/v1/webhook-endpoints/{ep_id}",
        headers=op_headers,
        json={"is_active": False},
    )
    assert deact.status_code == 200
    assert (
        client.post(
            "/api/v1/ingress/cis-events",
            content=b'{"account_number":"ACC-PAY-777"}',
            headers={
                "Content-Type": "application/json",
                "X-Event-Type": "payment.received",
                "Authorization": "Bearer secret-bearer-tok-1",
            },
        ).status_code
        == 409
    )

    # Delete route; Delete endpoint requires OPS_REPLAY_ADMIN (403 for operator, 204 for admin)
    assert (
        client.delete(
            f"/api/v1/webhook-endpoints/{ep_id}/routes/{pay_route_id}", headers=op_headers
        ).status_code
        == 204
    )
    assert (
        client.delete(f"/api/v1/webhook-endpoints/{ep_id}", headers=op_headers).status_code == 403
    )
    assert (
        client.delete(f"/api/v1/webhook-endpoints/{ep_id}", headers=admin_headers).status_code
        == 204
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connections_delete_remove_entity_ssrf_and_protocol_probes() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = _MemConnRepo()
    run_repo = _MemSyncRunRepo()
    orch = _FakeSyncOrchestrator()

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            sync_run_repo=run_repo,
            sync_orchestrator=orch,
            allow_http_endpoints=True,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    # IMDS endpoint blocked even when allow_http_endpoints=True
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

    # Create REST connection with secret_ref, then PATCH to NONE clearing secret_ref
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

    # Save entity, list entity runs, remove entity, and delete connection (admin only)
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

    # Create SFTP and WEBHOOK connections and verify probe / discovery-not-supported paths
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
@pytest.mark.asyncio
async def test_webhook_mtls_trusted_proxy_and_kafka_probe_error_paths() -> None:
    assert _ip_in_trusted_cidrs("::ffff:10.1.2.3", ("10.0.0.0/8",)) is True
    assert _ip_in_trusted_cidrs("192.168.1.5", ("10.0.0.0/8",)) is False
    assert _ip_in_trusted_cidrs("not-an-ip", ("10.0.0.0/8",)) is False
    assert _ip_in_trusted_cidrs("10.1.2.3", ("bad-cidr/99", "10.0.0.0/8")) is True

    wh_repo = _MemWebhookRepo()
    raw_repo = _MemRawEventRepo()
    conn_repo = _MemConnRepo()
    dispatcher = _FakeIngressDispatcher(signal_delivered=True)
    ep = WebhookEndpoint.create(
        endpoint_slug="mtls-trusted",
        name="mTLS Trusted",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=mdm.utility.internal",
    ).unwrap()
    await wh_repo.save_endpoint(ep)
    await wh_repo.save_route(
        WebhookEventRoute.create(
            endpoint_id=ep.id,
            event_pattern="meter.remote_disconnect",
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
            target_ref="energy.RemoteDisconnectBatchWorkflow",
            priority=10,
        ).unwrap()
    )
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=wh_repo,
        raw_event_repo=raw_repo,
        connection_repo=conn_repo,
        ingress_dispatcher=dispatcher,
        trusted_proxy_cidrs=("10.0.0.0/8",),
        allowed_command_workflows=frozenset({"energy.RemoteDisconnectBatchWorkflow"}),
    )

    bad_verify = await uc.execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="mtls-trusted",
            raw_body=b'{"external_batch_id":"M1"}',
            headers={
                "X-Event-Type": "meter.remote_disconnect",
                "X-SSL-Client-Verify": "FAILED",
                "X-Client-Cert-Subject": "CN=mdm.utility.internal",
            },
            query_params={},
            peer_ip="::ffff:10.5.6.7",
        )
    )
    assert bad_verify.is_err

    bad_subj = await uc.execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="mtls-trusted",
            raw_body=b'{"external_batch_id":"M2"}',
            headers={
                "X-Event-Type": "meter.remote_disconnect",
                "X-SSL-Client-Verify": "SUCCESS",
                "X-Client-Cert-Subject": "CN=other.utility.internal",
            },
            query_params={},
            peer_ip="::ffff:10.5.6.7",
        )
    )
    assert bad_subj.is_err

    ok_mtls = await uc.execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="mtls-trusted",
            raw_body=b'{"external_batch_id":"M3"}',
            headers={
                "X-Event-Type": "meter.remote_disconnect",
                "X-SSL-Client-Verify": "SUCCESS",
                "X-Client-Cert-Subject": "CN=mdm.utility.internal",
            },
            query_params={},
            peer_ip="::ffff:10.5.6.7",
        )
    )
    assert ok_mtls.is_ok

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=InMemoryOpsStore(),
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


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_payment_cleared_signal_routes_by_account_number() -> None:
    wh_repo = _MemWebhookRepo()
    raw_repo = _MemRawEventRepo()
    conn_repo = _MemConnRepo()
    cmd_repo = _MemDeviceCommandRepo()
    dispatcher = _FakeIngressDispatcher(signal_delivered=True)
    secrets = _MemSecretProvider({"cis-wh-secret": "top-secret-cis"})

    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-PAY-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd-remote_disconnect_commands-MDM-PAY-1",
        now_utc=now,
    ).unwrap()
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-PAY-1",
        meter_serial="MTR-PAY-1",
        account_number="ACC-PAY-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    cmd_repo.commands[cmd.id] = cmd

    ep = WebhookEndpoint.create(
        endpoint_slug="cis-payments",
        name="CIS Payments",
        verification_strategy=VerificationStrategy.BEARER_TOKEN,
        primary_secret_ref="cis-wh-secret",
    ).unwrap()
    await wh_repo.save_endpoint(ep)
    await wh_repo.save_route(
        WebhookEventRoute.create(
            endpoint_id=ep.id,
            event_pattern="cis.payment.posted",
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
            target_ref="payment_cleared",
            correlation_key_path="account_number",
            priority=10,
        ).unwrap()
    )

    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=wh_repo,
        raw_event_repo=raw_repo,
        connection_repo=conn_repo,
        device_command_repo=cmd_repo,
        ingress_dispatcher=dispatcher,
        secret_provider=secrets,
    )
    res = await uc.execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="cis-payments",
            raw_body=json.dumps({"account_number": "ACC-PAY-1", "payment_id": "PAY-99"}).encode(),
            headers={
                "Authorization": "Bearer top-secret-cis",
                "X-Event-Type": "cis.payment.posted",
            },
            query_params={},
        )
    )
    assert res.is_ok
    assert len(dispatcher.signaled) == 1
    wf_id, sig_name, sig_payload = dispatcher.signaled[0]
    assert wf_id == "cmd-remote_disconnect_commands-MDM-PAY-1"
    assert sig_name == "payment_cleared"
    assert sig_payload["correlation_key"] == "ACC-PAY-1"
    assert isinstance(sig_payload["raw_event_id"], str)
