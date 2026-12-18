"""Production lifespan composition root tests for create_production_app startup/teardown."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api import create_production_app
from config import RuntimeSettings


def _write_manifest(tmp_path: Path, *, name: str = "Platform Root") -> Path:
    manifest_path = tmp_path / "authz_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "org_units": [
                    {
                        "org_unit_id": "opco_root",
                        "name": name,
                        "level": "OPERATING_COMPANY",
                        "hierarchy_path": "opco_root",
                    }
                ],
                "principals": [],
            }
        ),
        encoding="utf-8",
    )
    return manifest_path


@pytest.mark.unit
def test_create_production_app_lifespan_wires_adapters_resets_on_shutdown(
    tmp_path: Path,
) -> None:
    manifest_path = _write_manifest(tmp_path, name="Acme Power")
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-prod-test",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
        }
    )
    app = create_production_app(settings=settings)
    assert app.title == "Integrena Energy Operations Cockpit API"
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        runtime = app.state.api_host
        assert runtime.authz_runtime is not None
        assert runtime.platform_ops_store is not None
        assert runtime.object_storage is not None
        assert runtime.replay_coordinator is not None
        assert runtime.pipeline_catalog is not None
        assert runtime.connection_health is not None
        assert runtime.module_catalog is not None
        assert runtime.module_catalog.module_names == ("energy",)
        assert "energy" in runtime.module_extensions.module_state
        assert runtime.policy_registry is runtime.module_catalog.policy_type_registry
        assert runtime.discovery_connector is not None
    assert app.state.api_host.authz_runtime is None


@pytest.mark.unit
def test_create_production_app_platform_only_mode_wires_empty_bundle(
    tmp_path: Path,
) -> None:
    manifest_path = _write_manifest(tmp_path)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-prod-platform-only",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
        }
    )
    app = create_production_app(settings=settings)
    assert app.title == "Integrena Operations Cockpit API"
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        runtime = app.state.api_host
        assert runtime.module_catalog is not None
        assert runtime.module_catalog.module_names == ()
        assert runtime.module_catalog.workflow_catalog == ()
        assert runtime.module_catalog.pipeline_specs == ()
    assert app.state.api_host.authz_runtime is None
