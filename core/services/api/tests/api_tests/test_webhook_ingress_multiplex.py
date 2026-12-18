"""Focused SRP HTTP tests for Unified Ingress DATA/COMMAND multiplexing, secret rotation, and allowlists."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import RawEventStatus
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    PlatformConnectionCategory,
    SyncMode,
)
from http_api import ApiModuleExtensions, CommandSignalTarget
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
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness
from ._ingress_test_fakes import (
    FakeIngressDispatcher,
    InMemoryCommandCorrelationResolver,
    build_stub_module_manifest,
    sign_hmac,
)

_ALLOWLISTED_WORKFLOW = "sample.CommandBatchWorkflow"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_unified_ingress_multiplexes_data_command_secret_rotation_late_callback() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    run_repo = InMemorySyncRunRepo()
    sync_orch = FakeSyncOrchestrator()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"gw_v1": "secret-old", "gw_v2": "secret-new"})

    conn = ConnectionSpec.create(
        slug="partner-gw",
        name="Partner Gateway",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://gw.internal",
    ).unwrap()
    await conn_repo.save_connection(conn)
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="Assets",
        canonical_entity_type="SAMPLE_ASSET",
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    await conn_repo.save_entity(entity)

    ep = WebhookEndpoint.create(
        endpoint_slug="partner-gw",
        name="Partner Gateway",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="gw_v1",
        bound_connection_id=conn.id,
    ).unwrap()
    ep = ep.rotate_secret("gw_v2").unwrap()
    await wh_repo.save_endpoint(ep)

    data_route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="asset.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=entity.id,
        priority=10,
    ).unwrap()
    cmd_route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="asset.command_batch",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref=_ALLOWLISTED_WORKFLOW,
        priority=10,
    ).unwrap()
    sig_route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="partner.command.result",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="command_result",
        correlation_key_path="command_id",
        priority=10,
    ).unwrap()
    await wh_repo.save_route(data_route)
    await wh_repo.save_route(cmd_route)
    await wh_repo.save_route(sig_route)

    resolver = InMemoryCommandCorrelationResolver(
        targets={
            (conn.id, "cmd_101"): CommandSignalTarget(
                workflow_ids=("cmd:partner-gw:BATCH-99",),
                matched_command_id="cmd_101",
            ),
        }
    )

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
            secret_provider=secrets,
        ),
        manifests=(
            build_stub_module_manifest(
                canonical_entities=frozenset({"SAMPLE_ASSET"}),
                webhook_workflows=frozenset({_ALLOWLISTED_WORKFLOW}),
            ),
        ),
        module_extensions=ApiModuleExtensions(
            command_correlation_resolver=resolver,
        ),
    )
    client = TestClient(app)
    now = datetime.now(UTC)
    ts = int(now.timestamp())

    cmd_body = json.dumps({"external_batch_id": "BATCH-100", "items": ["A-1", "A-2"]}).encode()
    res_cmd = client.post(
        "/api/v1/ingress/partner-gw",
        content=cmd_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "asset.command_batch",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-old", cmd_body, ts),
        },
    )
    assert res_cmd.status_code == 202
    assert res_cmd.json()["payload_semantic"] == "COMMAND"
    expected_hash = hashlib.sha256(f"{cmd_route.id}:BATCH-100".encode()).hexdigest()[:32]
    assert res_cmd.json()["workflow_id"] == f"cmd:partner-gw:{expected_hash}"
    assert len(dispatcher.started) == 1
    assert dispatcher.started[0][0] == _ALLOWLISTED_WORKFLOW

    data_body = json.dumps({"event_type": "asset.updated", "records": [{"serial": "A-1"}]}).encode()
    res_data = client.post(
        "/api/v1/ingress/partner-gw",
        content=data_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-new", data_body, ts),
        },
    )
    assert res_data.status_code == 202
    assert res_data.json()["payload_semantic"] == "DATA"
    assert res_data.json()["records_accepted"] == 1
    assert len(sync_orch.triggered) == 1

    dispatcher.signal_delivered = False
    sig_body = json.dumps({"command_id": "cmd_101", "status": "SUCCEEDED"}).encode()
    res_sig = client.post(
        "/api/v1/ingress/partner-gw?event=partner.command.result",
        content=sig_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-new", sig_body, ts),
        },
    )
    assert res_sig.status_code == 202
    assert res_sig.json()["late_callback_recorded"] is True
    assert len(resolver.late_callbacks) == 1
    assert resolver.late_callbacks[0][0] == "cmd_101"

    unmapped_body = json.dumps({"event_type": "unknown.event.xyz"}).encode()
    res_unmapped = client.post(
        "/api/v1/ingress/partner-gw",
        content=unmapped_body,
        headers={
            "Content-Type": "application/json",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-new", unmapped_body, ts),
        },
    )
    assert res_unmapped.status_code == 422
    assert any(e.status is RawEventStatus.REJECTED_UNMAPPED_ROUTE for e in raw_repo.events)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_route_rejects_non_allowlisted_start_workflow() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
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
            platform_ops_store=InMemoryPlatformOpsStore(),
            webhook_endpoint_repo=wh_repo,
        ),
        manifests=(
            build_stub_module_manifest(webhook_workflows=frozenset({_ALLOWLISTED_WORKFLOW})),
        ),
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
            "target_ref": "sample.DisallowedReplayWorkflow",
            "priority": 10,
        },
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "WORKFLOW_NOT_WEBHOOK_TRIGGERABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_hmac_replay_rejected_when_unsigned_headers_vary() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"sec_1": "hmac-secret-key"})

    ep = WebhookEndpoint.create(
        endpoint_slug="gw-replay-test",
        name="Gateway Replay Test",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_1",
    ).unwrap()
    await wh_repo.save_endpoint(ep)
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref=_ALLOWLISTED_WORKFLOW,
        priority=10,
    ).unwrap()
    await wh_repo.save_route(route)

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            webhook_endpoint_repo=wh_repo,
            raw_event_repo=raw_repo,
            connection_repo=conn_repo,
            ingress_dispatcher=dispatcher,
            secret_provider=secrets,
        ),
        manifests=(
            build_stub_module_manifest(webhook_workflows=frozenset({_ALLOWLISTED_WORKFLOW})),
        ),
    )
    client = TestClient(app)
    ts = int(datetime.now(UTC).timestamp())
    body = json.dumps({"external_batch_id": "BATCH-REPLAY-1"}).encode()
    sig = sign_hmac("hmac-secret-key", body, ts)

    first = client.post(
        "/api/v1/ingress/gw-replay-test",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "asset.command_batch",
            "X-Idempotency-Key": "idem-1",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sig,
        },
    )
    assert first.status_code == 202

    replay_varied = client.post(
        "/api/v1/ingress/gw-replay-test",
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
