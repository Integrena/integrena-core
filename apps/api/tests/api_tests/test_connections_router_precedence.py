"""Focused SRP contract tests for Connections router static-path precedence and OpenAPI surface."""

from __future__ import annotations

from typing import cast

import pytest
from fastapi.testclient import TestClient

from api import ApiRuntime, create_app
from api.ports import ConnectionHealthDto, ConnectionHealthPort
from config import CellSettings

from ._fakes import OidcTestHarness

_EXPECTED_CONNECTIONS_ROUTES: frozenset[tuple[str, str, tuple[str, ...], str]] = frozenset(
    {
        ("GET", "/api/v1/connections", ("connections",), "list_connections_api_v1_connections_get"),
        (
            "POST",
            "/api/v1/connections",
            ("connections",),
            "create_connection_api_v1_connections_post",
        ),
        (
            "GET",
            "/api/v1/connections/health",
            ("connections",),
            "get_connections_health_api_v1_connections_health_get",
        ),
        (
            "GET",
            "/api/v1/connections/catalog",
            ("connections",),
            "list_connector_catalog_api_v1_connections_catalog_get",
        ),
        (
            "GET",
            "/api/v1/connections/{connection_id}",
            ("connections",),
            "get_connection_detail_api_v1_connections__connection_id__get",
        ),
        (
            "PATCH",
            "/api/v1/connections/{connection_id}",
            ("connections",),
            "update_connection_api_v1_connections__connection_id__patch",
        ),
        (
            "DELETE",
            "/api/v1/connections/{connection_id}",
            ("connections",),
            "delete_connection_api_v1_connections__connection_id__delete",
        ),
        (
            "POST",
            "/api/v1/connections/{connection_id}/test",
            ("connections",),
            "test_connection_api_v1_connections__connection_id__test_post",
        ),
        (
            "GET",
            "/api/v1/connections/{connection_id}/runs",
            ("connections",),
            "list_connection_runs_api_v1_connections__connection_id__runs_get",
        ),
        (
            "POST",
            "/api/v1/connections/{connection_id}/discover",
            ("connections",),
            "discover_connection_entities_api_v1_connections__connection_id__discover_post",
        ),
        (
            "PUT",
            "/api/v1/connections/{connection_id}/entities",
            ("connections",),
            "save_connection_entities_api_v1_connections__connection_id__entities_put",
        ),
        (
            "POST",
            "/api/v1/connections/{connection_id}/entities/{entity_id}/sync",
            ("connections",),
            "trigger_entity_sync_api_v1_connections__connection_id__entities__entity_id__sync_post",
        ),
        (
            "POST",
            "/api/v1/connections/{connection_id}/entities/{entity_id}/stop",
            ("connections",),
            "stop_entity_sync_api_v1_connections__connection_id__entities__entity_id__stop_post",
        ),
        (
            "DELETE",
            "/api/v1/connections/{connection_id}/entities/{entity_id}",
            ("connections",),
            "remove_connection_entity_api_v1_connections__connection_id__entities__entity_id__delete",
        ),
        (
            "GET",
            "/api/v1/connections/{connection_id}/entities/{entity_id}/runs",
            ("connections",),
            "list_entity_runs_api_v1_connections__connection_id__entities__entity_id__runs_get",
        ),
        (
            "POST",
            "/api/v1/connections/{connection_id}/entities/{entity_id}/reset-checkpoint",
            ("connections",),
            "reset_entity_checkpoint_api_v1_connections__connection_id__entities__entity_id__reset_checkpoint_post",
        ),
        (
            "GET",
            "/api/v1/connections/{connection_id}/entities/{entity_id}/records",
            ("connections",),
            "list_connection_entity_records_api_v1_connections__connection_id__entities__entity_id__records_get",
        ),
        (
            "GET",
            "/api/v1/connections/{connection_id}/entities/{entity_id}/records/{record_id}",
            ("connections",),
            "get_connection_entity_record_detail_api_v1_connections__connection_id__entities__entity_id__records__record_id__get",
        ),
    }
)


class _EmptyConnectionHealth:
    async def list_connection_health(self) -> tuple[ConnectionHealthDto, ...]:
        return ()


@pytest.mark.unit
def test_connections_router_preserves_openapi_route_surface() -> None:
    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(authz_runtime=None),
        plugins=(),
    )
    schema = app.openapi()
    actual = {
        (method.upper(), path, tuple(op.get("tags", ())), str(op.get("operationId", "")))
        for path, methods in schema["paths"].items()
        if path.startswith("/api/v1/connections")
        for method, op in methods.items()
        if isinstance(op, dict)
    }
    assert actual == _EXPECTED_CONNECTIONS_ROUTES


@pytest.mark.unit
def test_connections_router_static_paths_precede_parameterized_connection_id() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            connection_health=cast("ConnectionHealthPort", _EmptyConnectionHealth()),
        ),
        plugins=(),
    )
    client = TestClient(app)
    cat_resp = client.get(
        "/api/v1/connections/catalog",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert cat_resp.status_code == 200
    assert "items" in cat_resp.json()

    health_resp = client.get(
        "/api/v1/connections/health",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert health_resp.status_code == 200
    assert health_resp.json() == {"items": []}
