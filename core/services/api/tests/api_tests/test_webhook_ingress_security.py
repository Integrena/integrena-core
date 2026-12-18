"""Focused SRP security tests for mTLS spoofing, trusted proxy CIDRs, HMAC replay, and route IDOR."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
from api.application.webhooks.auth import is_ip_in_trusted_cidrs
from api.main import create_app
from api.ports import ApiRuntime
from connections import ConnectionProtocol, ConnectionSpec, PlatformConnectionCategory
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
    InMemoryConnectionRepo,
    InMemoryRawEventRepo,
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
async def test_ingress_security_blocks_mtls_spoofing_signal_injection_route_idor() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    ops_store = InMemoryPlatformOpsStore()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider({"partner_sec": "secret-partner"})

    partner_conn = ConnectionSpec.create(
        slug="partner-rest",
        name="Partner REST",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://partner.internal",
    ).unwrap()
    await conn_repo.save_connection(partner_conn)

    ep_mtls = WebhookEndpoint.create(
        endpoint_slug="mtls-gw",
        name="mTLS Gateway",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=gw.internal",
    ).unwrap()
    await wh_repo.save_endpoint(ep_mtls)
    r_mtls = WebhookEventRoute.create(
        endpoint_id=ep_mtls.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref=_ALLOWLISTED_WORKFLOW,
    ).unwrap()
    await wh_repo.save_route(r_mtls)

    ep_partner = WebhookEndpoint.create(
        endpoint_slug="partner-callback",
        name="Partner Callback",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="partner_sec",
        bound_connection_id=partner_conn.id,
    ).unwrap()
    await wh_repo.save_endpoint(ep_partner)
    r_partner = WebhookEventRoute.create(
        endpoint_id=ep_partner.id,
        event_pattern="partner.command.result",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="command_result",
        correlation_key_path="external_cmd_id",
    ).unwrap()
    await wh_repo.save_route(r_partner)

    resolver = InMemoryCommandCorrelationResolver(
        targets={
            (partner_conn.id, "EXT-CMD-42"): CommandSignalTarget(
                workflow_ids=("cmd:gw:B-1",),
                matched_command_id="cmd_42",
            ),
        }
    )

    oidc = OidcTestHarness()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            webhook_endpoint_repo=wh_repo,
            raw_event_repo=raw_repo,
            connection_repo=conn_repo,
            ingress_dispatcher=dispatcher,
            secret_provider=secrets,
            trusted_proxy_cidrs=(),
        ),
        manifests=(
            build_stub_module_manifest(webhook_workflows=frozenset({_ALLOWLISTED_WORKFLOW})),
        ),
        module_extensions=ApiModuleExtensions(
            command_correlation_resolver=resolver,
        ),
    )
    client = TestClient(app)
    ts = int(datetime.now(UTC).timestamp())

    spoof_res = client.post(
        "/api/v1/ingress/mtls-gw",
        content=b'{"external_batch_id":"X"}',
        headers={
            "Content-Type": "application/json",
            "X-SSL-Client-Verify": "SUCCESS",
            "X-Client-Cert-Subject": "CN=gw.internal",
        },
    )
    assert spoof_res.status_code == 401
    assert spoof_res.json()["detail"]["code"] == "UNTRUSTED_MTLS_PROXY"

    inject_body = json.dumps(
        {"external_cmd_id": "UNKNOWN-999", "workflow_id": "sensitive-admin-workflow"}
    ).encode()
    inject_res = client.post(
        "/api/v1/ingress/partner-callback",
        content=inject_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "partner.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-partner", inject_body, ts),
        },
    )
    assert inject_res.status_code == 404
    assert inject_res.json()["detail"]["code"] == "SIGNAL_TARGET_NOT_FOUND"
    assert len(dispatcher.signaled) == 0

    ok_body = json.dumps({"external_cmd_id": "EXT-CMD-42", "status": "SUCCEEDED"}).encode()
    ok_res = client.post(
        "/api/v1/ingress/partner-callback",
        content=ok_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "partner.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-partner", ok_body, ts),
        },
    )
    assert ok_res.status_code == 202
    assert ok_res.json()["workflow_id"] == "cmd:gw:B-1"
    assert len(dispatcher.signaled) == 1

    replay_res = client.post(
        "/api/v1/ingress/partner-callback",
        content=ok_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "partner.command.result",
            "X-Integrena-Timestamp": str(ts),
            "X-Integrena-Signature": sign_hmac("secret-partner", ok_body, ts),
        },
    )
    assert replay_res.status_code == 409
    assert replay_res.json()["detail"]["code"] == "DUPLICATE_WEBHOOK_DELIVERY"

    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    idor_res = client.delete(
        f"/api/v1/webhook-endpoints/{ep_mtls.id}/routes/{r_partner.id}",
        headers=op_headers,
    )
    assert idor_res.status_code == 404
    assert r_partner.id in wh_repo.routes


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
        allowed_mtls_subject="CN=gw.internal",
    ).unwrap()
    await wh_repo.save_endpoint(ep)
    await wh_repo.save_route(
        WebhookEventRoute.create(
            endpoint_id=ep.id,
            event_pattern="asset.command_batch",
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
            target_ref=_ALLOWLISTED_WORKFLOW,
            priority=10,
        ).unwrap()
    )
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=wh_repo,
        raw_event_repo=raw_repo,
        connection_repo=conn_repo,
        ingress_dispatcher=dispatcher,
        trusted_proxy_cidrs=("10.0.0.0/8",),
        allowed_command_workflows=frozenset({_ALLOWLISTED_WORKFLOW}),
    )

    bad_verify = await uc.execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="mtls-trusted",
            raw_body=b'{"external_batch_id":"M1"}',
            headers={
                "X-Event-Type": "asset.command_batch",
                "X-SSL-Client-Verify": "FAILED",
                "X-Client-Cert-Subject": "CN=gw.internal",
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
                "X-Event-Type": "asset.command_batch",
                "X-SSL-Client-Verify": "SUCCESS",
                "X-Client-Cert-Subject": "CN=other.internal",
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
                "X-Event-Type": "asset.command_batch",
                "X-SSL-Client-Verify": "SUCCESS",
                "X-Client-Cert-Subject": "CN=gw.internal",
            },
            query_params={},
            peer_ip="::ffff:10.5.6.7",
        )
    )
    assert ok_mtls.is_ok
