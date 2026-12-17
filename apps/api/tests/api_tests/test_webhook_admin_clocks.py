"""Focused SRP unit tests for Webhook naive-clock guards, UNSET pass-through, and fail-closed checks."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api import ApiRuntime, create_app
from api.application.webhooks import (
    CreateWebhookEndpointCommand,
    CreateWebhookEndpointUseCase,
    CreateWebhookEventRouteCommand,
    CreateWebhookEventRouteUseCase,
    DeleteWebhookEndpointUseCase,
    DeleteWebhookEventRouteCommand,
    DeleteWebhookEventRouteUseCase,
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
    RotateWebhookSecretCommand,
    RotateWebhookSecretUseCase,
    UpdateWebhookEndpointCommand,
    UpdateWebhookEndpointUseCase,
)
from api.ports import AuthenticatedOperator, OpsStorePort
from audit import RawEventAuditRepositoryPort
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from config import CellSettings
from seedwork import UNSET, DomainError, Result
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

from ._fakes import InMemoryOpsStore, OidcTestHarness


def _admin_operator() -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject="usr_wh_admin",
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("admin",),
        ),
        client_ip="127.0.0.1",
        roles=("admin",),
    )


def _build_webhook_fixture() -> tuple[WebhookEndpoint, WebhookEventRoute]:
    now = datetime(2026, 6, 1, tzinfo=UTC)
    route = WebhookEventRoute.create(
        endpoint_id="ig_whe_1",
        event_pattern="meter.disconnected",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="hes_command_result",
        correlation_key_path="command_id",
        now_utc=now,
    ).unwrap()
    endpoint = WebhookEndpoint.create(
        endpoint_id="ig_whe_1",
        endpoint_slug="hes-events",
        name="HES Events",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="env://PRIMARY_SECRET",
        bound_connection_id="ig_con_hes1",
        now_utc=now,
    ).unwrap()
    return (
        WebhookEndpoint(
            id=endpoint.id,
            endpoint_slug=endpoint.endpoint_slug,
            name=endpoint.name,
            description=endpoint.description,
            verification_strategy=endpoint.verification_strategy,
            primary_secret_ref=endpoint.primary_secret_ref,
            secondary_secret_ref=endpoint.secondary_secret_ref,
            allowed_mtls_subject=endpoint.allowed_mtls_subject,
            secret_rotated_at_utc=endpoint.secret_rotated_at_utc,
            bound_connection_id=endpoint.bound_connection_id,
            is_active=endpoint.is_active,
            event_routes=(route,),
            created_at_utc=endpoint.created_at_utc,
            updated_at_utc=endpoint.updated_at_utc,
        ),
        route,
    )


class _SingleWebhookRepo:
    def __init__(self, ep: WebhookEndpoint) -> None:
        self.ep = ep

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        if bound_connection_id is not None and self.ep.bound_connection_id != bound_connection_id:
            return ()
        return (self.ep,)

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        return self.ep if endpoint_id == self.ep.id else None

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        return self.ep if endpoint_slug == self.ep.endpoint_slug else None

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        self.ep = endpoint
        return Result.ok(endpoint)

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        _ = endpoint_id
        return Result.ok(True)

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        return Result.ok(route)

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        _ = (endpoint_id, route_id)
        return Result.ok(True)


def _naive_clock() -> datetime:
    return datetime(2026, 6, 1, 12, 0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_admin_use_cases_reject_naive_clock() -> None:
    endpoint_with_route, route = _build_webhook_fixture()
    repo = _SingleWebhookRepo(endpoint_with_route)
    ops = cast("OpsStorePort", InMemoryOpsStore())
    op = _admin_operator()

    for res in (
        await CreateWebhookEndpointUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ops,
            clock=_naive_clock,
        ).execute(
            CreateWebhookEndpointCommand(
                endpoint_slug="new-hook",
                name="New Hook",
                primary_secret_ref="env://HOOK_SECRET",
            ),
            operator=op,
        ),
        await UpdateWebhookEndpointUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ops,
            clock=_naive_clock,
        ).execute(UpdateWebhookEndpointCommand(endpoint_id="ig_whe_1", name="New"), operator=op),
        await RotateWebhookSecretUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ops,
            clock=_naive_clock,
        ).execute(
            RotateWebhookSecretCommand(
                endpoint_id="ig_whe_1",
                new_primary_secret_ref="env://NEXT_SECRET",
                reason="Quarterly rotation",
            ),
            operator=op,
        ),
        await DeleteWebhookEndpointUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ops,
            clock=_naive_clock,
        ).execute("ig_whe_1", operator=op),
        await CreateWebhookEventRouteUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ops,
            clock=_naive_clock,
        ).execute(
            CreateWebhookEventRouteCommand(
                endpoint_id="ig_whe_1",
                event_pattern="meter.updated",
                payload_semantic=PayloadSemantic.DATA,
                dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
                target_ref="ig_ce_1",
            ),
            operator=op,
        ),
        await DeleteWebhookEventRouteUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ops,
            clock=_naive_clock,
        ).execute(
            DeleteWebhookEventRouteCommand(endpoint_id="ig_whe_1", route_id=route.id),
            operator=op,
        ),
    ):
        assert res.is_err
        assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_receive_ingress_rejects_naive_clock() -> None:
    endpoint_with_route, _ = _build_webhook_fixture()
    repo = _SingleWebhookRepo(endpoint_with_route)

    class _NoopRawEventRepo:
        pass

    res = await ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=repo,
        raw_event_repo=cast("RawEventAuditRepositoryPort", _NoopRawEventRepo()),
        clock=_naive_clock,
    ).execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug="hes-events",
            raw_body=b"{}",
            headers={},
            query_params={},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_create_webhook_route_fails_closed_when_bound_connection_repo_missing() -> None:
    endpoint_with_route, _ = _build_webhook_fixture()
    repo = _SingleWebhookRepo(endpoint_with_route)
    res = await CreateWebhookEventRouteUseCase(
        webhook_endpoint_repo=repo,
        connection_repo=None,
        ops_store=cast("OpsStorePort", InMemoryOpsStore()),
    ).execute(
        CreateWebhookEventRouteCommand(
            endpoint_id="ig_whe_1",
            event_pattern="meter.updated",
            payload_semantic=PayloadSemantic.DATA,
            dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
            target_ref="ig_ce_1",
        ),
        operator=_admin_operator(),
    )
    assert res.is_err
    assert res.unwrap_err().code == "CONNECTIONS_STORE_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_update_webhook_endpoint_preserves_unset_fields() -> None:
    now = datetime(2026, 6, 1, tzinfo=UTC)
    endpoint_with_route, _ = _build_webhook_fixture()
    repo = _SingleWebhookRepo(endpoint_with_route)
    ops = cast("OpsStorePort", InMemoryOpsStore())

    upd_res = await UpdateWebhookEndpointUseCase(
        webhook_endpoint_repo=repo,
        ops_store=ops,
        clock=lambda: now,
    ).execute(
        UpdateWebhookEndpointCommand(
            endpoint_id="ig_whe_1",
            name="HES Events Renamed",
            primary_secret_ref=UNSET,
            bound_connection_id=UNSET,
        ),
        operator=_admin_operator(),
    )
    assert upd_res.is_ok
    updated = upd_res.unwrap()
    assert updated.name == "HES Events Renamed"
    assert updated.primary_secret_ref == "env://PRIMARY_SECRET"
    assert updated.bound_connection_id == "ig_con_hes1"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_update_webhook_endpoint_clears_bound_connection_on_explicit_none() -> None:
    now = datetime(2026, 6, 1, tzinfo=UTC)
    endpoint_with_route, _ = _build_webhook_fixture()
    repo = _SingleWebhookRepo(endpoint_with_route)
    ops = cast("OpsStorePort", InMemoryOpsStore())

    upd_res = await UpdateWebhookEndpointUseCase(
        webhook_endpoint_repo=repo,
        ops_store=ops,
        clock=lambda: now,
    ).execute(
        UpdateWebhookEndpointCommand(
            endpoint_id="ig_whe_1",
            bound_connection_id=None,
        ),
        operator=_admin_operator(),
    )
    assert upd_res.is_ok
    assert upd_res.unwrap().bound_connection_id is None


@pytest.mark.unit
def test_put_webhook_endpoint_http_distinguishes_explicit_null_from_omitted_field() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_operator")
    endpoint_with_route, _ = _build_webhook_fixture()
    repo = _SingleWebhookRepo(endpoint_with_route)
    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=cast("OpsStorePort", InMemoryOpsStore()),
            webhook_endpoint_repo=repo,
        ),
        plugins=(),
    )
    client = TestClient(app)
    resp = client.put(
        "/api/v1/webhook-endpoints/ig_whe_1",
        headers={"Authorization": f"Bearer {token}"},
        json={"bound_connection_id": None},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["bound_connection_id"] is None
    assert body["primary_secret_ref"] == "env://PRIMARY_SECRET"
