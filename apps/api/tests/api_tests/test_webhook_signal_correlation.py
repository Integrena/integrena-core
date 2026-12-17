"""Focused SRP tests for COMMAND SIGNAL_WORKFLOW correlation, IDOR isolation, and Claim-Check."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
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
async def test_signal_workflow_blocks_cross_connection_idor_enforces_claim_check() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    cmd_repo = InMemoryDeviceCommandRepo()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"hes_a_sec": "secret-a", "hes_b_sec": "secret-b"})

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
        ),
        plugin_extensions=ApiPluginRuntimeExtensions(
            command_correlation_resolver=EnergyCommandCorrelationResolver(command_repo=cmd_repo),
        ),
    )
    client = TestClient(app)
    ts = int(now.timestamp())
    body = json.dumps(
        {"command_id": cmd_owned_by_a.id, "status": "SUCCEEDED", "pii_note": "sensitive"}
    ).encode()

    idor_resp = client.post(
        "/api/v1/ingress/hes-b-ep",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-b", body, ts),
        },
    )
    assert idor_resp.status_code == 404
    assert len(dispatcher.signaled) == 0

    legit_resp = client.post(
        "/api/v1/ingress/hes-a-ep",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "hes.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-a", body, ts),
        },
    )
    assert legit_resp.status_code == 202
    assert len(dispatcher.signaled) == 1
    signal_payload = dispatcher.signaled[0][2]
    assert "body" not in signal_payload
    assert "raw_event_id" in signal_payload


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_payment_cleared_signal_routes_by_account_number() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    cmd_repo = InMemoryDeviceCommandRepo()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"cis-wh-secret": "top-secret-cis"})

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
        command_correlation_resolver=EnergyCommandCorrelationResolver(command_repo=cmd_repo),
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


@pytest.mark.unit
async def test_signal_workflow_fails_closed_503_when_correlation_resolver_unwired() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"cis-wh-secret": "top-secret-cis"})

    ep = WebhookEndpoint.create(
        endpoint_slug="cis-payments-unwired",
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
        command_correlation_resolver=None,
        ingress_dispatcher=dispatcher,
        secret_provider=secrets,
    )
    res = await uc.execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="cis-payments-unwired",
            raw_body=json.dumps({"account_number": "ACC-PAY-1"}).encode(),
            headers={
                "Authorization": "Bearer top-secret-cis",
                "X-Event-Type": "cis.payment.posted",
            },
            query_params={},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "COMMAND_CORRELATION_UNAVAILABLE"
