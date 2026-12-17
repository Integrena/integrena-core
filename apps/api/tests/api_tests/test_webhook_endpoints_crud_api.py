"""Focused SRP HTTP tests for Webhook Endpoint CRUD, auth strategies, rotation, and fan-out."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    PlatformConnectionCategory,
    SyncMode,
)
from http_api import ApiPluginRuntimeExtensions, CommandSignalTarget

from ._connection_test_fakes import (
    FakeSecretProvider,
    InMemoryConnectionRepo,
    InMemoryRawEventRepo,
    InMemorySyncRunRepo,
    InMemoryWebhookEndpointRepo,
)
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness
from ._ingress_test_fakes import (
    FakeIngressDispatcher,
    InMemoryCommandCorrelationResolver,
    StubLayer1SolutionPlugin,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_endpoints_crud_auth_strategies_account_signal_fanout() -> None:
    wh_repo = InMemoryWebhookEndpointRepo()
    raw_repo = InMemoryRawEventRepo()
    conn_repo = InMemoryConnectionRepo()
    run_repo = InMemorySyncRunRepo()
    ops_store = InMemoryPlatformOpsStore()
    dispatcher = FakeIngressDispatcher(signal_delivered=True)
    secrets = FakeSecretProvider(
        {
            "api_key_sec": "secret-api-key-1",
            "bearer_sec": "secret-bearer-tok-1",
            "hmac_sec_v1": "hmac-v1",
            "hmac_sec_v2": "hmac-v2",
        }
    )

    conn = ConnectionSpec.create(
        slug="billing-system",
        name="Billing System",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://billing.internal",
    ).unwrap()
    other_conn = ConnectionSpec.create(
        slug="other-system",
        name="Other System",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://other.internal",
    ).unwrap()
    await conn_repo.save_connection(conn)
    await conn_repo.save_connection(other_conn)
    other_entity = ConnectionEntityConfig.create(
        connection_id=other_conn.id,
        source_entity_name="OtherOrders",
        canonical_entity_type="SAMPLE_ORDER",
        sync_mode=SyncMode.WEBHOOK,
    ).unwrap()
    await conn_repo.save_entity(other_entity)

    resolver = InMemoryCommandCorrelationResolver(
        targets={
            (conn.id, "ACC-PAY-777"): CommandSignalTarget(
                workflow_ids=("cmd:billing:pay-1",),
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
            sync_run_repo=run_repo,
            ingress_dispatcher=dispatcher,
            secret_provider=secrets,
            trusted_proxy_cidrs=("10.0.0.0/8", "127.0.0.1/32"),
            allow_http_endpoints=True,
        ),
        plugins=(StubLayer1SolutionPlugin(canonical_entities=frozenset({"SAMPLE_ORDER"})),),
        plugin_extensions=ApiPluginRuntimeExtensions(
            command_correlation_resolver=resolver,
        ),
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}
    admin_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_replay_admin')}"}

    ep_create = client.post(
        "/api/v1/webhook-endpoints",
        headers=op_headers,
        json={
            "endpoint_slug": "billing-events",
            "name": "Billing Payment Gateway",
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
            "endpoint_slug": "billing-events",
            "name": "Duplicate",
            "verification_strategy": "SHARED_HEADER_SECRET",
            "primary_secret_ref": "api_key_sec",
        },
    )
    assert dup_ep.status_code == 409

    listed_eps = client.get("/api/v1/webhook-endpoints", headers=op_headers)
    assert listed_eps.status_code == 200
    assert len(listed_eps.json()["items"]) == 1
    assert listed_eps.json()["items"][0]["id"] == ep_id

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

    assert (
        client.post(
            "/api/v1/ingress/billing-events",
            content=b'{"account_number":"ACC-PAY-777"}',
            headers={"Content-Type": "application/json", "X-Event-Type": "payment.received"},
        ).status_code
        == 401
    )
    pay_body = b'{"account_number":"ACC-PAY-777","amount":120.5}'
    ok_pay = client.post(
        "/api/v1/ingress/billing-events",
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
        "/api/v1/ingress/billing-events",
        content=pay_body,
        headers={
            "Content-Type": "application/json",
            "X-Event-Type": "payment.received",
            "X-API-Key": "secret-api-key-1",
            "X-Idempotency-Key": "pay-idem-1",
        },
    )
    assert dup_pay.status_code == 409

    patch_bearer = client.put(
        f"/api/v1/webhook-endpoints/{ep_id}",
        headers=op_headers,
        json={
            "name": "Billing Bearer Gateway",
            "verification_strategy": "BEARER_TOKEN",
            "primary_secret_ref": "bearer_sec",
        },
    )
    assert patch_bearer.status_code == 200
    assert (
        client.post(
            "/api/v1/ingress/billing-events",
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
            "/api/v1/ingress/billing-events",
            content=b'{"account_number":"ACC-PAY-777"}',
            headers={
                "Content-Type": "application/json",
                "X-Event-Type": "payment.received",
                "Authorization": "Bearer secret-bearer-tok-1",
            },
        ).status_code
        == 202
    )

    rot_resp = client.post(
        f"/api/v1/webhook-endpoints/{ep_id}/rotate-secret",
        headers=op_headers,
        json={"new_primary_secret_ref": "hmac_sec_v2", "reason": "Quarterly key rotation"},
    )
    assert rot_resp.status_code == 200
    assert rot_resp.json()["secondary_secret_ref"] == "bearer_sec"

    deact = client.put(
        f"/api/v1/webhook-endpoints/{ep_id}",
        headers=op_headers,
        json={"is_active": False},
    )
    assert deact.status_code == 200
    assert (
        client.post(
            "/api/v1/ingress/billing-events",
            content=b'{"account_number":"ACC-PAY-777"}',
            headers={
                "Content-Type": "application/json",
                "X-Event-Type": "payment.received",
                "Authorization": "Bearer secret-bearer-tok-1",
            },
        ).status_code
        == 409
    )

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
