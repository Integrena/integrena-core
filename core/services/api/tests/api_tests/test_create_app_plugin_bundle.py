"""Unit tests verifying create_app honors pre-built module_catalog isolation."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from config import RuntimeSettings
from runtime.api import compose_api_module_catalog

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


@pytest.mark.unit
def test_create_app_with_empty_module_catalog_ignores_env_enabled_modules() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            module_catalog=compose_api_module_catalog(()),
        ),
    )
    assert app.state.api_host.module_catalog is not None
    assert app.state.api_host.module_catalog.module_names == ()
    assert app.state.api_host.module_catalog.workflow_catalog == ()
    assert app.state.api_host.module_catalog.supported_canonical_entity_types == frozenset()
    resp = TestClient(app).get(
        "/api/v1/connections/catalog",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    vendors = {item["vendor"] for item in resp.json()["items"]}
    # Common 16-connector catalog lives in core/connectors independent of enabled modules
    assert "generic_rest" in vendors
    assert "sap_isu" in vendors
    assert len(vendors) == 16
