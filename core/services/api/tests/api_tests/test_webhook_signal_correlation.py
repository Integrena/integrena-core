"""Focused SRP tests for COMMAND SIGNAL_WORKFLOW correlation, IDOR isolation, and Claim-Check."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
from api.main import create_app
from api.ports import ApiRuntime
from connections import ConnectionProtocol, ConnectionSpec, PlatformConnectionCategory
from http_api import ApiPluginRuntimeExtensions, CommandSignalTarget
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
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness
from ._ingress_test_fakes import (
    FakeIngressDispatcher,
    InMemoryCommandCorrelationResolver,
    sign_hmac,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_signal_workflow_blocks_cross_connection_idor_enforces_claim_check() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"conn_a_sec": "secret-a", "conn_b_sec": "secret-b"})

    conn_a = ConnectionSpec.create(
        slug="partner-a",
        name="Partner A",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://partner-a.internal",
    ).unwrap()
    conn_b = ConnectionSpec.create(
        slug="partner-b",
        name="Partner B",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://partner-b.internal",
    ).unwrap()
    await conn_repo.save_connection(conn_a)
    await conn_repo.save_connection(conn_b)

    ep_a = WebhookEndpoint.create(
        endpoint_slug="partner-a-ep",
        name="Partner A Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="conn_a_sec",
        bound_connection_id=conn_a.id,
    ).unwrap()
    ep_b = WebhookEndpoint.create(
        endpoint_slug="partner-b-ep",
        name="Partner B Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="conn_b_sec",
        bound_connection_id=conn_b.id,
    ).unwrap()
    await wh_repo.save_endpoint(ep_a)
    await wh_repo.save_endpoint(ep_b)
    for ep in (ep_a, ep_b):
        await wh_repo.save_route(
            WebhookEventRoute.create(
                endpoint_id=ep.id,
                event_pattern="partner.command.result",
                payload_semantic=PayloadSemantic.COMMAND,
                dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
                target_ref="command_result",
                correlation_key_path="command_id",
                priority=10,
            ).unwrap()
        )

    resolver = InMemoryCommandCorrelationResolver(
        targets={
            (conn_a.id, "cmd_owned_by_a"): CommandSignalTarget(
                workflow_ids=("cmd:partner:BATCH-IDOR",),
                matched_command_id="cmd_owned_by_a",
            ),
        }
    )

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
        plugins=(),
        plugin_extensions=ApiPluginRuntimeExtensions(
            command_correlation_resolver=resolver,
        ),
    )
    client = TestClient(app)
    ts = int(datetime.now(UTC).timestamp())
    body = json.dumps(
        {"command_id": "cmd_owned_by_a", "status": "SUCCEEDED", "pii_note": "sensitive"}
    ).encode()

    idor_resp = client.post(
        "/api/v1/ingress/partner-b-ep",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "partner.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-b", body, ts),
        },
    )
    assert idor_resp.status_code == 404
    assert len(dispatcher.signaled) == 0

    legit_resp = client.post(
        "/api/v1/ingress/partner-a-ep",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "partner.command.result",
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
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"billing-wh-secret": "top-secret-billing"})

    resolver = InMemoryCommandCorrelationResolver(
        targets={
            (None, "ACC-PAY-1"): CommandSignalTarget(
                workflow_ids=("cmd-batch-PAY-1",),
            ),
        }
    )

    ep = WebhookEndpoint.create(
        endpoint_slug="billing-payments",
        name="Billing Payments",
        verification_strategy=VerificationStrategy.BEARER_TOKEN,
        primary_secret_ref="billing-wh-secret",
    ).unwrap()
    await wh_repo.save_endpoint(ep)
    await wh_repo.save_route(
        WebhookEventRoute.create(
            endpoint_id=ep.id,
            event_pattern="billing.payment.posted",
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
        command_correlation_resolver=resolver,
        ingress_dispatcher=dispatcher,
        secret_provider=secrets,
    )
    res = await uc.execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="billing-payments",
            raw_body=json.dumps({"account_number": "ACC-PAY-1", "payment_id": "PAY-99"}).encode(),
            headers={
                "Authorization": "Bearer top-secret-billing",
                "X-Event-Type": "billing.payment.posted",
            },
            query_params={},
        )
    )
    assert res.is_ok
    assert len(dispatcher.signaled) == 1
    wf_id, sig_name, sig_payload = dispatcher.signaled[0]
    assert wf_id == "cmd-batch-PAY-1"
    assert sig_name == "payment_cleared"
    assert sig_payload["correlation_key"] == "ACC-PAY-1"
    assert isinstance(sig_payload["raw_event_id"], str)


@pytest.mark.unit
async def test_signal_workflow_fails_closed_503_when_correlation_resolver_unwired() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"billing-wh-secret": "top-secret-billing"})

    ep = WebhookEndpoint.create(
        endpoint_slug="billing-payments-unwired",
        name="Billing Payments",
        verification_strategy=VerificationStrategy.BEARER_TOKEN,
        primary_secret_ref="billing-wh-secret",
    ).unwrap()
    await wh_repo.save_endpoint(ep)
    await wh_repo.save_route(
        WebhookEventRoute.create(
            endpoint_id=ep.id,
            event_pattern="billing.payment.posted",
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
            endpoint_slug="billing-payments-unwired",
            raw_body=json.dumps({"account_number": "ACC-PAY-1"}).encode(),
            headers={
                "Authorization": "Bearer top-secret-billing",
                "X-Event-Type": "billing.payment.posted",
            },
            query_params={},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "COMMAND_CORRELATION_UNAVAILABLE"
