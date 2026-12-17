"""SRP unit tests for EnergyApiPlugin and composed ApiPluginBundle."""

from __future__ import annotations

import pytest

from connections import PLATFORM_CONNECTOR_CATALOG
from energy_api_plugin import (
    ENERGY_CONNECTOR_CATALOG,
    ENERGY_WORKFLOW_CATALOG,
    EnergyApiPlugin,
    build_energy_api_plugin,
)
from energy_store import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
from plugins.api import ApiSolutionPlugin, compose_api_plugin_bundle, load_api_plugins


@pytest.mark.unit
def test_energy_api_plugin_satisfies_protocol() -> None:
    plugin = build_energy_api_plugin()
    assert isinstance(plugin, EnergyApiPlugin)
    assert isinstance(plugin, ApiSolutionPlugin)
    assert plugin.name == "energy"
    loaded = load_api_plugins(("energy",))
    assert len(loaded) == 1
    assert loaded[0].name == "energy"


@pytest.mark.unit
def test_energy_api_plugin_composes_full_bundle() -> None:
    bundle = compose_api_plugin_bundle((build_energy_api_plugin(),))
    assert bundle.plugin_names == ("energy",)
    assert len(bundle.connector_catalog) == len(ENERGY_CONNECTOR_CATALOG) + len(
        PLATFORM_CONNECTOR_CATALOG
    )
    assert len(bundle.workflow_catalog) == len(ENERGY_WORKFLOW_CATALOG)
    assert "energy.OutageBatchWorkflow" in bundle.non_pii_workflow_types
    assert "energy.RemoteDisconnectBatchWorkflow" not in bundle.non_pii_workflow_types
    assert "energy.RemoteDisconnectBatchWorkflow" in bundle.webhook_command_workflows
    assert bundle.policy_type_registry.get(ENERGY_REMOTE_DISCONNECT_POLICY_TYPE) is not None
    assert bundle.discovery_catalog.normalize_canonical_entity_type("meter_asset") == "METER_ASSET"
    assert len(bundle.pipeline_specs) == 3
    assert bundle.default_replay_workflow_name == "energy.ReplayWorkflow"
    assert bundle.default_connection_sync_workflow_name == "energy.ConnectionEntitySyncWorkflow"
    assert bundle.api_title == "Integrena Energy Operations Cockpit API"
    assert {"HES", "MDM", "OMS", "GENERIC"} <= bundle.allowed_connection_categories
    assert "METER_ASSET" in bundle.supported_canonical_entity_types
    assert "METER_EVENT" in bundle.non_pii_delivery_source_ref_types
