"""Security regression tests for entity-scoped connection routes and source_entity_name validation."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime, AuthenticatedOperator
from authz import PlatformCapability
from config import RuntimeSettings
from http_api import AuthzRuntimePort
from seedwork import DomainError, Result

from ._connection_test_fakes import (
    FakeSyncOrchestrator,
    InMemoryConnectionRepo,
    InMemorySyncRunRepo,
)
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


class _RecordingAuthzRuntime(AuthzRuntimePort):
    """AuthzRuntimePort decorator recording every (capability, resource_type, resource_id)."""

    def __init__(self, inner: AuthzRuntimePort) -> None:
        self._inner = inner
        self.calls: list[tuple[str, str, str | None]] = []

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
        cap = (
            required_capability.value
            if isinstance(required_capability, PlatformCapability)
            else str(required_capability)
        )
        self.calls.append((cap, resource_type, resource_id))
        return await self._inner.authorize_request(
            bearer_token=bearer_token,
            required_capability=required_capability,
            resource_type=resource_type,
            resource_id=resource_id,
            org_unit_id=org_unit_id,
            client_ip=client_ip,
            isolation_scope=isolation_scope,
            required_root_org_unit_id=required_root_org_unit_id,
            requested_tenant_id=requested_tenant_id,
        )


def _build_connections_test_client() -> tuple[
    OidcTestHarness,
    _RecordingAuthzRuntime,
    TestClient,
]:
    oidc = OidcTestHarness()
    recorder = _RecordingAuthzRuntime(oidc.authz_runtime)
    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=recorder,
            platform_ops_store=InMemoryPlatformOpsStore(),
            connection_repo=InMemoryConnectionRepo(),
            sync_run_repo=InMemorySyncRunRepo(),
            sync_orchestrator=FakeSyncOrchestrator(),
            allow_http_endpoints=True,
        ),
    )
    return oidc, recorder, TestClient(app)


@pytest.mark.unit
def test_entity_scoped_connection_routes_propagate_resource_id_to_pdp() -> None:
    oidc, recorder, client = _build_connections_test_client()
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    created = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "sap-isu-pdp-prop",
            "name": "SAP IS-U PDP",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://localhost:9100/enterprise",
            "auth_type": "NONE",
        },
    )
    assert created.status_code == 201
    conn_id = created.json()["id"]

    saved = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "MeterAssets",
                    "canonical_entity_type": "METER_ASSET",
                    "is_enabled": True,
                    "sync_mode": "MANUAL",
                }
            ]
        },
    )
    assert saved.status_code == 200
    entity_id = saved.json()["items"][0]["id"]

    recorder.calls.clear()

    discover_res = client.post(f"/api/v1/connections/{conn_id}/discover", headers=op_headers)
    put_res = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "MeterAssets",
                    "canonical_entity_type": "METER_ASSET",
                    "is_enabled": True,
                    "sync_mode": "MANUAL",
                }
            ]
        },
    )
    sync_res = client.post(
        f"/api/v1/connections/{conn_id}/entities/{entity_id}/sync",
        headers=op_headers,
        json={},
    )
    stop_res = client.post(
        f"/api/v1/connections/{conn_id}/entities/{entity_id}/stop",
        headers=op_headers,
        json={"clear_schedule": True},
    )
    reset_res = client.post(
        f"/api/v1/connections/{conn_id}/entities/{entity_id}/reset-checkpoint",
        headers=op_headers,
        json={"reason": "Replay window reset"},
    )
    runs_res = client.get(
        f"/api/v1/connections/{conn_id}/entities/{entity_id}/runs", headers=op_headers
    )
    del_res = client.delete(
        f"/api/v1/connections/{conn_id}/entities/{entity_id}", headers=op_headers
    )

    assert [r.status_code for r in (put_res, sync_res, stop_res, runs_res, del_res)] == [
        200,
        202,
        200,
        200,
        204,
    ]
    assert discover_res.status_code != 403
    assert reset_res.status_code in (200, 403)
    assert recorder.calls == [
        (PlatformCapability.OPS_OPERATOR.value, "connection", conn_id),
        (PlatformCapability.OPS_OPERATOR.value, "connection", conn_id),
        (PlatformCapability.OPS_OPERATOR.value, "connection", conn_id),
        (PlatformCapability.OPS_OPERATOR.value, "connection", conn_id),
        (PlatformCapability.OPS_REPLAY_ADMIN.value, "connection", conn_id),
        (PlatformCapability.OPS_VIEWER.value, "connection", conn_id),
        (PlatformCapability.OPS_OPERATOR.value, "connection", conn_id),
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    "malicious_source_entity",
    [
        "../etc/passwd",
        "../../secret",
        "..\\windows\\system32",
        "MeterAssets/../Other",
    ],
)
def test_connection_entity_rejects_source_entity_name_path_traversal(
    malicious_source_entity: str,
) -> None:
    oidc, _recorder, client = _build_connections_test_client()
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    created = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": f"sap-isu-trav-{abs(hash(malicious_source_entity)) % 10000}",
            "name": "SAP Traversal Test",
            "category": "ERP",
            "vendor": "sap_isu",
            "protocol": "REST",
            "endpoint_url": "http://localhost:9100/enterprise",
            "auth_type": "NONE",
        },
    )
    assert created.status_code == 201
    conn_id = created.json()["id"]

    res = client.put(
        f"/api/v1/connections/{conn_id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": malicious_source_entity,
                    "canonical_entity_type": "METER_ASSET",
                    "is_enabled": True,
                    "sync_mode": "MANUAL",
                }
            ]
        },
    )
    assert res.status_code == 422
