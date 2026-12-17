"""Focused SRP security tests for mTLS spoofing, trusted proxy CIDRs, HMAC replay, and route IDOR."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
from api.application.webhooks.auth import is_ip_in_trusted_cidrs
from api.main import create_app
from api.ports import ApiRuntime
from connections import ConnectionProtocol, ConnectionSpec
from energy_api_plugin import EnergyCommandCorrelationResolver
from energy_canonical import (
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandType,
)
from http_api import ApiPluginRuntimeExtensions
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

from ._connection_test_fakes import (
    FakeSecretProvider,
    InMemoryConnectionRepo,
    InMemoryRawEventRepo,
    InMemoryWebhookEndpointRepo,
)
from ._fakes import InMemoryOpsStore, OidcTestHarness
from ._ingress_test_fakes import FakeIngressDispatcher, InMemoryDeviceCommandRepo, sign_hmac


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ingress_security_blocks_mtls_spoofing_signal_injection_route_idor() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    cmd_repo = InMemoryDeviceCommandRepo()
    ops_store = InMemoryOpsStore()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"hes_sec": "secret-hes"})

    hes_conn = ConnectionSpec.create(
        slug="landis-gyr-hes",
        name="Landis+Gyr HES",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.internal",
    ).unwrap()
    await conn_repo.save_connection(hes_conn)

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
            trusted_proxy_cidrs=(),
        ),
        plugin_extensions=ApiPluginRuntimeExtensions(
            command_correlation_resolver=EnergyCommandCorrelationResolver(command_repo=cmd_repo),
        ),
    )
    client = TestClient(app)
    ts = int(now.timestamp())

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
            "X-Integrena-Signature": sign_hmac("secret-hes", inject_body, ts),
        },
    )
    assert inject_res.status_code == 404
    assert inject_res.json()["detail"]["code"] == "SIGNAL_TARGET_NOT_FOUND"
    assert len(dispatcher.signaled) == 0

    ok_body = json.dumps({"hes_command_id": "LG-CMD-42", "status": "SUCCEEDED"}).encode()
    ok_res = client.post(
        "/api/v1/ingress/landis-gyr-hes",
        content=ok_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-hes", ok_body, ts),
        },
    )
    assert ok_res.status_code == 202
    assert ok_res.json()["workflow_id"] == "cmd:oracle-mdm:B-HES-1"
    assert len(dispatcher.signaled) == 1

    replay_res = client.post(
        "/api/v1/ingress/landis-gyr-hes",
        content=ok_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-hes", ok_body, ts),
        },
    )
    assert replay_res.status_code == 409
    assert replay_res.json()["detail"]["code"] == "DUPLICATE_WEBHOOK_DELIVERY"

    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    idor_res = client.delete(
        f"/api/v1/webhook-endpoints/{ep_mtls.id}/routes/{r_hes.id}",
        headers=op_headers,
    )
    assert idor_res.status_code == 404
    assert r_hes.id in wh_repo.routes


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_mtls_trusted_proxy_verification_rules() -> None:
    assert is_ip_in_trusted_cidrs("::ffff:10.1.2.3", ("10.0.0.0/8",)) is True
    assert is_ip_in_trusted_cidrs("192.168.1.5", ("10.0.0.0/8",)) is False
    assert is_ip_in_trusted_cidrs("not-an-ip", ("10.0.0.0/8",)) is False
    assert is_ip_in_trusted_cidrs("10.1.2.3", ("bad-cidr/99", "10.0.0.0/8")) is True

    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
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
