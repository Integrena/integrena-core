"""Zero-mock unit tests for runtime loader, ModuleManifest, StreamTriggerSpec, and catalog."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

from connections import PipelineGraphSpec, PipelineStageNode
from runtime import (
    EntityDefinition,
    ModuleManifest,
    StreamTriggerSpec,
    load_module_manifests,
)
from runtime.api import compose_api_module_catalog as compose_full_api_module_catalog
from runtime.catalog import DEFAULT_API_TITLE, compose_api_module_catalog, empty_api_module_catalog
from temporal.contracts import (
    StreamDispatchMode,
    WorkflowCatalogEntryDto,
    WorkflowCategory,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)


@dataclass(frozen=True)
class _FakeEntryPoint:
    name: str
    value: str
    target: object

    def load(self) -> object:
        return self.target


@pytest.mark.unit
def test_load_module_manifests_resolves_requested_entry_points() -> None:
    manifest = ModuleManifest(name="demo", display_title="Demo API")
    eps = (_FakeEntryPoint(name="demo", value="demo:build", target=lambda: manifest),)
    loaded = load_module_manifests(("demo",), entry_points_fn=lambda _grp: eps)
    assert loaded == (manifest,)


@pytest.mark.unit
def test_load_module_manifests_fails_closed_when_missing() -> None:
    with pytest.raises(ValueError, match="not installed"):
        load_module_manifests(("missing",), entry_points_fn=lambda _grp: ())


@pytest.mark.unit
def test_load_module_manifests_rejects_mismatched_manifest_name() -> None:
    manifest = ModuleManifest(name="other")
    eps = (_FakeEntryPoint(name="demo", value="demo:build", target=lambda: manifest),)
    with pytest.raises(ValueError, match="mismatched manifest name"):
        load_module_manifests(("demo",), entry_points_fn=lambda _grp: eps)


@pytest.mark.unit
def test_load_module_manifests_rejects_duplicate_entry_point() -> None:
    manifest = ModuleManifest(name="demo")
    eps = (
        _FakeEntryPoint(name="demo", value="a:build", target=lambda: manifest),
        _FakeEntryPoint(name="DEMO", value="b:build", target=lambda: manifest),
    )
    with pytest.raises(ValueError, match="Duplicate entry point"):
        load_module_manifests(("demo",), entry_points_fn=lambda _grp: eps)


@pytest.mark.unit
def test_stream_trigger_spec_validates_signal_workflow_fields() -> None:
    spec = StreamTriggerSpec(
        trigger_name="cmd_signal",
        topic="demo.responses.v1",
        consumer_group="g-resp",
        workflow_type_name="demo.CommandWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
        signal_name="command_result",
        correlation_key_path="command_id",
        fallback_correlation_key_paths=("external_id",),
    )
    assert spec.signal_name == "command_result"
    assert spec.fallback_correlation_key_paths == ("external_id",)


@pytest.mark.unit
def test_stream_trigger_spec_rejects_missing_signal_fields() -> None:
    with pytest.raises(ValueError, match="signal_name"):
        StreamTriggerSpec(
            trigger_name="bad_sig",
            topic="t1",
            consumer_group="g1",
            workflow_type_name="demo.Wf",
            task_queue=WorkflowTaskQueue.DEFAULT,
            dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
            correlation_key_path="cmd_id",
        )


@pytest.mark.unit
def test_stream_trigger_spec_forbids_signal_fields_on_non_signal_mode() -> None:
    with pytest.raises(ValueError, match="only valid when dispatch_mode is SIGNAL_WORKFLOW"):
        StreamTriggerSpec(
            trigger_name="bad_start",
            topic="t1",
            consumer_group="g1",
            workflow_type_name="demo.Wf",
            task_queue=WorkflowTaskQueue.DEFAULT,
            dispatch_mode=StreamDispatchMode.START_ASYNC,
            signal_name="unexpected",
        )


@pytest.mark.unit
def test_compose_api_module_catalog_includes_all_16_builtin_connectors_in_platform_only_mode() -> (
    None
):
    catalog = compose_full_api_module_catalog(())
    assert catalog.api_title == DEFAULT_API_TITLE
    assert len(catalog.connector_catalog) == 16
    assert catalog.supported_canonical_entity_types == frozenset()
    assert empty_api_module_catalog().connector_catalog == ()


@pytest.mark.unit
def test_compose_api_module_catalog_overlays_module_source_entity_mappings() -> None:
    manifest = ModuleManifest(
        name="demo",
        display_title="Demo Cell API",
        entities=(
            EntityDefinition(
                entity_key="accounts",
                canonical_type="ACCOUNT",
                label="Accounts",
                table_name="accounts",
            ),
        ),
        source_entity_mappings={("sap_isu", "BusinessPartner"): "ACCOUNT"},
    )
    catalog = compose_api_module_catalog((manifest,))
    assert catalog.api_title == "Demo Cell API"
    assert catalog.supported_canonical_entity_types == frozenset({"ACCOUNT"})
    assert catalog.discovery_catalog.resolve_source_entity_mapping(
        "sap_isu", "BusinessPartner"
    ) == ("ACCOUNT")


@pytest.mark.unit
def test_compose_api_module_catalog_rejects_duplicate_conflicts() -> None:
    m1 = ModuleManifest(
        name="alpha",
        entities=(
            EntityDefinition(
                entity_key="orders",
                canonical_type="ORDER",
                label="Orders",
                table_name="orders",
            ),
        ),
        source_entity_mappings={("sap_isu", "WorkOrder"): "ORDER"},
        workflows=(
            WorkflowCatalogEntryDto(
                workflow_type="alpha.SyncWorkflow",
                display_name="Sync",
                category=WorkflowCategory.BUSINESS,
                trigger_kind=WorkflowTriggerKind.MANUAL,
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                description="Demo sync workflow.",
                contains_pii=False,
            ),
        ),
        webhook_command_workflows=frozenset({"alpha.CmdWorkflow"}),
        pipeline_specs=(
            PipelineGraphSpec(
                pipeline_id="pipe-1",
                name="Pipe 1",
                stages=(
                    PipelineStageNode(
                        stage_id="s1",
                        label="Stage 1",
                        kind="INGEST",
                    ),
                ),
            ),
        ),
        default_replay_workflow_name="alpha.ReplayWorkflow",
        default_connection_sync_workflow_name="alpha.SyncWorkflow",
    )
    ok_cat = compose_api_module_catalog((m1,))
    assert "alpha.SyncWorkflow" in ok_cat.non_pii_workflow_types
    assert ok_cat.default_replay_workflow_name == "alpha.ReplayWorkflow"
    assert ok_cat.default_connection_sync_workflow_name == "alpha.SyncWorkflow"

    with pytest.raises(ValueError, match="Duplicate ModuleManifest"):
        compose_api_module_catalog((m1, m1))

    with pytest.raises(ValueError, match="Duplicate EntityDefinition"):
        compose_api_module_catalog(
            (
                m1,
                ModuleManifest(
                    name="beta",
                    entities=(
                        EntityDefinition(
                            entity_key="orders",
                            canonical_type="OTHER",
                            label="Orders",
                            table_name="beta_orders",
                        ),
                    ),
                ),
            )
        )

    with pytest.raises(ValueError, match="Conflicting source_entity_mappings"):
        compose_api_module_catalog(
            (
                m1,
                ModuleManifest(
                    name="beta",
                    source_entity_mappings={("sap_isu", "WorkOrder"): "CONFLICT"},
                ),
            )
        )

    with pytest.raises(ValueError, match="Duplicate workflow catalog entry"):
        compose_api_module_catalog((m1, ModuleManifest(name="beta", workflows=m1.workflows)))

    with pytest.raises(ValueError, match="Duplicate webhook command workflow"):
        compose_api_module_catalog(
            (
                m1,
                ModuleManifest(name="beta", webhook_command_workflows=m1.webhook_command_workflows),
            )
        )

    with pytest.raises(ValueError, match="Duplicate pipeline_id"):
        compose_api_module_catalog(
            (m1, ModuleManifest(name="beta", pipeline_specs=m1.pipeline_specs))
        )

    with pytest.raises(ValueError, match="Conflicting default replay workflow"):
        compose_api_module_catalog(
            (m1, ModuleManifest(name="beta", default_replay_workflow_name="beta.Replay"))
        )

    with pytest.raises(ValueError, match="Conflicting default connection sync workflow"):
        compose_api_module_catalog(
            (m1, ModuleManifest(name="beta", default_connection_sync_workflow_name="beta.Sync"))
        )
