"""Unit tests verifying create_app honors pre-built plugin_bundle isolation."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from config import RuntimeSettings
from plugins.api import compose_api_plugin_bundle

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


@pytest.mark.unit
def test_create_app_with_empty_plugin_bundle_ignores_env_enabled_solutions() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            plugin_bundle=compose_api_plugin_bundle(()),
        ),
    )
    assert app.state.api_host.plugin_bundle is not None
    assert app.state.api_host.plugin_bundle.plugin_names == ()
    resp = TestClient(app).get(
        "/api/v1/connections/catalog",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    vendors = {item["vendor"] for item in resp.json()["items"]}
    assert "sap_isu" not in vendors
    assert "generic_rest" in vendors
