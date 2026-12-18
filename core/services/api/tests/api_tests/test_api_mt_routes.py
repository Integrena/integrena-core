"""Unit tests for Multi-Tenant FastAPI /readyz, webhook slug directory, and public ingress binding."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from typing import cast

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.application.webhooks import (
    CreateWebhookEndpointCommand,
    CreateWebhookEndpointUseCase,
    DeleteWebhookEndpointUseCase,
    UpdateWebhookEndpointCommand,
    UpdateWebhookEndpointUseCase,
)
from api.ports import ApiRuntime
from api.routers.health import router as health_router
from api.routers.webhooks.ingress_routes import router as ingress_router
from audit import RawEventAuditRepositoryPort
from config import RuntimeSettings
from connections import ConnectionRepositoryPort, SyncRunRepositoryPort
from sharding.domain.context import TenantContext, bound_tenant_context, current_tenant_context
from sharding.testing.fakes import InMemoryWebhookIngressDirectory
from webhooks import WebhookTenantBindingDto

from ._mt_test_fakes import (
    NullConnectionRepo,
    NullRawEventRepo,
    NullSyncRunRepo,
    StubAuthzRuntime,
    StubOpsStore,
    StubReadinessProbe,
    TenantIsolatedWebhookRepo,
    mt_operator,
)


@pytest.mark.unit
def test_readyz_uses_control_plane_readiness_probe() -> None:
    app = FastAPI()
    app.include_router(health_router)
    app.state.settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    probe = StubReadinessProbe(ready=False)
    app.state.api_host = ApiRuntime(
        authz_runtime=StubAuthzRuntime(),
        readiness_probe=probe,
    )

    with TestClient(app) as client:
        assert client.get("/readyz").status_code == 503
        probe.ready = True
        assert client.get("/readyz").status_code == 200


@pytest.mark.unit
async def test_webhook_directory_two_phase_lifecycle_compensates_failures() -> None:
    repo = TenantIsolatedWebhookRepo()
    directory = InMemoryWebhookIngressDirectory()
    failing_ops = StubOpsStore(fail_audit=True)
    ok_ops = StubOpsStore(fail_audit=False)
    op = mt_operator("acme")

    with bound_tenant_context(TenantContext(tenant_id="acme", app_slug="platform")):
        failed = await CreateWebhookEndpointUseCase(
            webhook_endpoint_repo=repo,
            ops_store=failing_ops,
            webhook_directory=directory,
        ).execute(
            CreateWebhookEndpointCommand(
                endpoint_slug="erp-hook",
                name="ERP Hook",
                primary_secret_ref="sec_hmac",
            ),
            operator=op,
        )
        assert failed.is_err
        assert "erp-hook" not in directory.bindings

        created = await CreateWebhookEndpointUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ok_ops,
            webhook_directory=directory,
        ).execute(
            CreateWebhookEndpointCommand(
                endpoint_slug="erp-hook",
                name="ERP Hook",
                primary_secret_ref="sec_hmac",
            ),
            operator=op,
        )
        assert created.is_ok
        ep = created.unwrap()
        assert directory.bindings["erp-hook"].tenant_id == "acme"
        assert directory.bindings["erp-hook"].is_active is True

        paused = await UpdateWebhookEndpointUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ok_ops,
            webhook_directory=directory,
        ).execute(UpdateWebhookEndpointCommand(endpoint_id=ep.id, is_active=False), operator=op)
        assert paused.is_ok
        assert directory.bindings["erp-hook"].is_active is False

        deleted = await DeleteWebhookEndpointUseCase(
            webhook_endpoint_repo=repo,
            ops_store=ok_ops,
            webhook_directory=directory,
        ).execute(ep.id, operator=op)
        assert deleted.is_ok
        assert "erp-hook" not in directory.bindings


@pytest.mark.unit
def test_public_webhook_ingress_binds_resolved_tenant_context() -> None:
    app = FastAPI()
    app.include_router(ingress_router)
    repo = TenantIsolatedWebhookRepo()
    directory = InMemoryWebhookIngressDirectory()
    app.state.settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})

    @contextlib.contextmanager
    def _binder(tenant_id: str, app_slug: str) -> Iterator[None]:
        with bound_tenant_context(TenantContext(tenant_id=tenant_id, app_slug=app_slug)):
            yield

    app.state.api_host = ApiRuntime(
        authz_runtime=StubAuthzRuntime(),
        webhook_endpoint_repo=repo,
        raw_event_repo=cast(RawEventAuditRepositoryPort, NullRawEventRepo()),
        connection_repo=cast(ConnectionRepositoryPort, NullConnectionRepo()),
        sync_run_repo=cast(SyncRunRepositoryPort, NullSyncRunRepo()),
        webhook_directory=directory,
        ingress_tenant_binder=_binder,
    )

    with TestClient(app) as client:
        missing_resp = client.post("/api/v1/ingress/acme-hook", json={"ok": True})
        assert missing_resp.status_code == 404

    directory.bindings["acme-hook"] = WebhookTenantBindingDto(
        endpoint_slug="acme-hook",
        tenant_id="acme",
        app_slug="platform",
        is_active=True,
    )
    with TestClient(app) as client:
        not_provisioned = client.post("/api/v1/ingress/acme-hook", json={"ok": True})
        assert not_provisioned.status_code == 404
        assert repo.observed_ingress_tenants == ["acme"]
        assert current_tenant_context() is None
