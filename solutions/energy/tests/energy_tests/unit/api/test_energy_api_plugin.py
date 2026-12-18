"""SRP unit tests for Energy ModuleManifest, ApiModuleSpec, and composed ApiModuleCatalog."""

from __future__ import annotations

import pytest

from connectors import build_builtin_manifest_registry
from energy.api.module import build_api_module
from energy.catalog import ENERGY_WORKFLOW_CATALOG
from energy.entities.policy_schemas import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
from energy.manifest import ENERGY_MODULE_NAME, build_module
from runtime import (
    ModuleManifest,
    load_module_manifests,
)
from runtime.api import ApiModuleSpec, compose_api_module_catalog, resolve_api_modules


@pytest.mark.unit
def test_energy_module_manifest_loads_via_entry_point() -> None:
    manifest = build_module()
    assert isinstance(manifest, ModuleManifest)
    assert manifest.name == ENERGY_MODULE_NAME == "energy"
    assert manifest.api_module_factory is not None
    assert manifest.worker_module_factory is not None
    assert manifest.migrations_dir is not None and manifest.migrations_dir.is_dir()

    loaded = load_module_manifests(("energy",))
    assert len(loaded) == 1
    assert loaded[0].name == "energy"

    api_modules = resolve_api_modules(loaded)
    assert len(api_modules) == 1
    assert isinstance(api_modules[0], ApiModuleSpec)
    assert api_modules[0].name == "energy"
    assert len(api_modules[0].routers) == len(build_api_module().routers)


@pytest.mark.unit
def test_energy_module_manifest_composes_full_api_catalog() -> None:
    catalog = compose_api_module_catalog((build_module(),))
    assert catalog.module_names == ("energy",)
    assert len(catalog.connector_catalog) == len(build_builtin_manifest_registry().list_manifests())
    assert len(catalog.workflow_catalog) == len(ENERGY_WORKFLOW_CATALOG)
    assert "energy.OutageBatchWorkflow" in catalog.non_pii_workflow_types
    assert "energy.RemoteDisconnectBatchWorkflow" not in catalog.non_pii_workflow_types
    assert "energy.RemoteDisconnectBatchWorkflow" in catalog.webhook_command_workflows
    assert catalog.policy_type_registry.get(ENERGY_REMOTE_DISCONNECT_POLICY_TYPE) is not None
    assert catalog.discovery_catalog.normalize_canonical_entity_type("meter_asset") == "METER_ASSET"
    assert len(catalog.pipeline_specs) == 3
    assert catalog.default_replay_workflow_name == "energy.ReplayWorkflow"
    assert catalog.default_connection_sync_workflow_name == "energy.ConnectionEntitySyncWorkflow"
    assert catalog.api_title == "Integrena Energy Operations Cockpit API"
    assert {"HES", "MDM", "OMS", "GENERIC"} <= catalog.allowed_connection_categories
    assert "METER_ASSET" in catalog.supported_canonical_entity_types
    assert "METER_EVENT" in catalog.non_pii_delivery_source_ref_types
