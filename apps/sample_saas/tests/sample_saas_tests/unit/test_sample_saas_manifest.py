"""Unit tests for ``sample_saas`` declarative module manifest and overlay spec."""

from __future__ import annotations

import pytest

from config import RuntimeSettings
from http_api.module_extensions import ApiHostContext
from sample_saas.api import CAP_ITEMS_READ, CAP_ITEMS_WRITE, build_api_module
from sample_saas.manifest import build_module


@pytest.mark.unit
def test_sample_saas_manifest_declares_overlay_spec() -> None:
    manifest = build_module()
    assert manifest.name == "sample_saas"
    assert [c.code for c in manifest.capability_descriptors] == [CAP_ITEMS_READ, CAP_ITEMS_WRITE]
    assert len(manifest.tenant_overlay_specs) == 1
    assert manifest.tenant_overlay_specs[0].table_name == "sample_workspace_items"
    assert manifest.tenant_overlay_specs[0].unique_constraints[0].constraint_name == (
        "uq_sample_workspace_items_slug"
    )

    api_spec = build_api_module()
    assert api_spec.name == "sample_saas"
    assert len(api_spec.routers) == 1
    with pytest.raises(RuntimeError, match="db_provider"):
        assert api_spec.build_extensions is not None
        api_spec.build_extensions(
            ApiHostContext(settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}))
        )
