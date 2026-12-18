"""Unit tests for ``sample_saas`` API routes, fail-closed checks, and tenant context binding."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from types import MappingProxyType

import httpx
import pytest
from fastapi import FastAPI

from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode, PlatformCapability
from http_api import ApiHostServices, AuthenticatedOperator, AuthzRuntimePort
from http_api.module_extensions import ApiModuleExtensions
from sample_saas.api import SampleSaasRuntime, build_api_module
from sample_saas.domain import WorkspaceItem
from sample_saas.repository import SampleWorkspaceRepositoryPort
from seedwork import ConflictError, DomainError, Result

_NOW = datetime(2026, 12, 18, 18, 0, tzinfo=UTC)


class _StubAuthz(AuthzRuntimePort):
    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
        isolation_scope: str = "default",
        required_root_org_unit_id: str | None = None,
        requested_tenant_id: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        del (
            required_capability,
            resource_type,
            resource_id,
            org_unit_id,
            client_ip,
            isolation_scope,
            required_root_org_unit_id,
            requested_tenant_id,
        )
        tenant_id = None if bearer_token == "no-tenant" else "tnt_alpha"
        return Result.ok(
            AuthenticatedOperator(
                subject="u1",
                org_unit_id="o1",
                tenant_id=tenant_id,
                actor_type=ActorType.HUMAN,
                decision=AuthzDecision(
                    effect=AuthzEffect.ALLOW,
                    reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                ),
            )
        )


@contextmanager
def _strict_tenant_binder(op: AuthenticatedOperator) -> Iterator[None]:
    if not op.tenant_id:
        raise PermissionError("MISSING_TENANT_CONTEXT")
    yield


class _FakeWorkspaceRepository(SampleWorkspaceRepositoryPort):
    def __init__(self) -> None:
        self.items: dict[str, WorkspaceItem] = {}

    async def create_item(self, item: WorkspaceItem) -> Result[WorkspaceItem, DomainError]:
        if item.slug in self.items:
            return Result.fail(ConflictError(code="ITEM_SLUG_CONFLICT", message="Duplicate slug."))
        self.items[item.slug] = item
        return Result.ok(item)

    async def get_by_slug(self, slug: str) -> WorkspaceItem | None:
        return self.items.get(slug.strip().lower())

    async def list_items(self) -> tuple[WorkspaceItem, ...]:
        return tuple(self.items.values())


@pytest.mark.unit
async def test_sample_saas_api_routes_fail_closed_when_unwired() -> None:
    api_spec = build_api_module()
    app = FastAPI()
    app.state.api_host = ApiHostServices(
        authz_runtime=_StubAuthz(),
        module_extensions=ApiModuleExtensions(module_state=MappingProxyType({})),
    )
    app.include_router(api_spec.routers[0])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://saas.test"
    ) as client:
        res = await client.get("/api/v1/sample-saas/items")
        assert res.status_code == 503


@pytest.mark.unit
async def test_sample_saas_api_enforces_tenant_binder_crud() -> None:
    api_spec = build_api_module()
    app = FastAPI()
    fake_repo = _FakeWorkspaceRepository()
    app.state.api_host = ApiHostServices(
        authz_runtime=_StubAuthz(),
        tenant_context_binder=_strict_tenant_binder,
        module_extensions=ApiModuleExtensions(
            module_state=MappingProxyType(
                {"sample_saas": SampleSaasRuntime(repo=fake_repo, clock=lambda: _NOW)}
            )
        ),
    )
    app.include_router(api_spec.routers[0])
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://saas.test"
    ) as client:
        missing_tenant = await client.get(
            "/api/v1/sample-saas/items",
            headers={"Authorization": "Bearer no-tenant"},
        )
        assert missing_tenant.status_code == 403
        assert missing_tenant.json()["detail"]["code"] == "MISSING_TENANT_CONTEXT"

        bad = await client.post(
            "/api/v1/sample-saas/items",
            json={"slug": "Bad Slug!", "title": "Nope"},
        )
        assert bad.status_code == 422

        created = await client.post(
            "/api/v1/sample-saas/items",
            json={"slug": "alpha-ws", "title": "Alpha"},
        )
        assert created.status_code == 201
        assert created.json()["slug"] == "alpha-ws"

        dup = await client.post(
            "/api/v1/sample-saas/items",
            json={"slug": "alpha-ws", "title": "Dup"},
        )
        assert dup.status_code == 409

        listed = await client.get("/api/v1/sample-saas/items")
        assert listed.status_code == 200
        assert [row["slug"] for row in listed.json()] == ["alpha-ws"]
