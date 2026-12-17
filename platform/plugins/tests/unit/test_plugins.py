"""SRP unit tests for platform/plugins entry-point discovery and bundle composition."""

from __future__ import annotations

from dataclasses import dataclass
from types import ModuleType

import pytest

import plugins as plugins_pkg
from authz import CapabilityDescriptor, PlatformCapability, RoleDefinitionDTO
from config import CellSettings
from connections import (
    PLATFORM_CONNECTOR_CATALOG,
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntitySchema,
    EntityDiscoveryCatalogPort,
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)
from plugins import (
    API_PLUGIN_ENTRY_POINT_GROUP,
    WORKER_PLUGIN_ENTRY_POINT_GROUP,
    ApiSolutionPlugin,
    CompositeDiscoveryCatalog,
    WorkerPlatformContext,
    WorkerPluginBundle,
    WorkerSolutionPlugin,
    compose_api_plugin_bundle,
    load_api_plugins,
    load_entry_point_factories,
    load_worker_plugins,
)
from policies import PolicyFieldSpec, PolicyFieldType, PolicyTypeDescriptor
from seedwork import DomainError, JsonDict, Result
from temporal import WorkflowCatalogEntryDto, WorkflowCategory, WorkflowTriggerKind


@dataclass(frozen=True)
class _FakeEntryPoint:
    name: str
    value: str
    group: str
    target: object

    def load(self) -> object:
        return self.target


class _CatalogA:
    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        return "WIDGET" if raw_type.strip().lower() == "widget" else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        if vendor == "acme":
            return (
                DiscoveredEntitySchema(
                    name="widgets", canonical_entity_type="WIDGET", primary_key="id"
                ),
            )
        return ()


class _CatalogB:
    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        return "SHIPMENT" if raw_type.strip().lower() == "shipment" else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        if vendor == "globex":
            return (
                DiscoveredEntitySchema(
                    name="shipments", canonical_entity_type="SHIPMENT", primary_key="id"
                ),
            )
        return ()


def _passthrough_validator(cfg: JsonDict) -> Result[JsonDict, DomainError]:
    return Result.ok(cfg)


class _StubApiPlugin:
    def __init__(
        self,
        *,
        name: str = "demo",
        vendor: str = "acme_erp",
        workflow_type: str = "demo.SyncWorkflow",
        contains_pii: bool = False,
        pipeline_id: str = "demo_pipeline",
        policy_type: str = "demo.rule",
        replay_wf: str | None = "demo.ReplayWorkflow",
        sync_wf: str | None = "demo.SyncWorkflow",
        extra_cap: str | None = "demo:execute",
        catalog: EntityDiscoveryCatalogPort | None = None,
    ) -> None:
        self._name = name
        self._vendor = vendor
        self._workflow_type = workflow_type
        self._contains_pii = contains_pii
        self._pipeline_id = pipeline_id
        self._policy_type = policy_type
        self._replay_wf = replay_wf
        self._sync_wf = sync_wf
        self._extra_cap = extra_cap
        self._catalog = catalog

    @property
    def name(self) -> str:
        return self._name

    def display_title(self) -> str | None:
        return f"Integrena {self._name.title()} API"

    def connector_catalog(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return (
            ConnectorCatalogItemDto(
                vendor=self._vendor,
                name="Acme ERP",
                category="ERP",
                protocol=ConnectionProtocol.REST,
                description="Demo ERP connector",
                default_auth_type=ConnectionAuthType.API_KEY,
            ),
        )

    def allowed_connection_categories(self) -> frozenset[str]:
        return frozenset({"ERP", "DEMO_CAT"})

    def supported_canonical_entity_types(self) -> frozenset[str]:
        return frozenset({"WIDGET"})

    def non_pii_delivery_source_ref_types(self) -> frozenset[str]:
        return frozenset({"WIDGET_BATCH"})

    def workflow_catalog(self) -> tuple[WorkflowCatalogEntryDto, ...]:
        return (
            WorkflowCatalogEntryDto(
                workflow_type=self._workflow_type,
                display_name="Demo Sync",
                category=WorkflowCategory.BUSINESS,
                trigger_kind=WorkflowTriggerKind.MANUAL,
                task_queue="default",
                description="Demo workflow",
                contains_pii=self._contains_pii,
            ),
        )

    def webhook_command_workflows(self) -> frozenset[str]:
        return frozenset({self._workflow_type})

    def pipeline_specs(self) -> tuple[PipelineGraphSpec, ...]:
        return (
            PipelineGraphSpec(
                pipeline_id=self._pipeline_id,
                name="Demo Pipeline",
                stages=(PipelineStageNode(stage_id="in", label="In", kind="INGEST"),),
                edges=(PipelineEdge(source_stage_id="in", target_stage_id="in"),),
            ),
        )

    def discovery_catalog(self) -> EntityDiscoveryCatalogPort | None:
        return self._catalog

    def policy_type_descriptors(self) -> tuple[PolicyTypeDescriptor, ...]:
        return (
            PolicyTypeDescriptor(
                policy_type=self._policy_type,
                display_name="Demo Rule",
                description="Demo rule descriptor",
                category="DEMO",
                default_config={"enabled": True},
                fields=(
                    PolicyFieldSpec(
                        key="enabled",
                        label="Enabled",
                        field_type=PolicyFieldType.BOOLEAN,
                    ),
                ),
                validator=_passthrough_validator,
            ),
        )

    def capability_descriptors(self) -> tuple[CapabilityDescriptor, ...]:
        if not self._extra_cap:
            return ()
        return (
            CapabilityDescriptor(
                code=self._extra_cap,
                display_name="Demo Execute",
                description="Execute demo action.",
            ),
        )

    def role_definitions(self) -> tuple[RoleDefinitionDTO, ...]:
        if not self._extra_cap:
            return ()
        return (
            RoleDefinitionDTO(
                role_id=f"role_{self._name}_exec",
                name="Demo Executor",
                capabilities=frozenset({PlatformCapability.OPS_VIEWER.value, self._extra_cap}),
                is_system=True,
            ),
        )

    def default_replay_workflow_name(self) -> str | None:
        return self._replay_wf

    def default_connection_sync_workflow_name(self) -> str | None:
        return self._sync_wf


class _StubWorkerPlugin:
    def __init__(self, *, name: str = "demo") -> None:
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    def validate_startup_config(
        self,
        settings: CellSettings,
        *,
        environ: object = None,
    ) -> None:
        _ = (settings, environ)

    def workflow_modules(self) -> tuple[ModuleType, ...]:
        return ()

    def passthrough_modules(self) -> tuple[str, ...]:
        return ("demo_pkg",)

    def build_worker_bundle(self, context: WorkerPlatformContext) -> WorkerPluginBundle:
        _ = context
        return WorkerPluginBundle(plugin_name=self._name)


@pytest.mark.unit
def test_load_entry_point_factories_returns_empty_for_no_requests() -> None:
    assert load_entry_point_factories(API_PLUGIN_ENTRY_POINT_GROUP, ()) == ()


@pytest.mark.unit
def test_load_entry_point_factories_fails_closed_when_missing() -> None:
    with pytest.raises(ValueError, match="not installed"):
        load_entry_point_factories(
            API_PLUGIN_ENTRY_POINT_GROUP,
            ("missing_plugin",),
            entry_points_fn=lambda _grp: (),
        )


@pytest.mark.unit
def test_load_entry_point_factories_fails_closed_on_duplicate_entry_point() -> None:
    ep1 = _FakeEntryPoint("demo", "pkg1:make", API_PLUGIN_ENTRY_POINT_GROUP, _StubApiPlugin)
    ep2 = _FakeEntryPoint("demo", "pkg2:make", API_PLUGIN_ENTRY_POINT_GROUP, _StubApiPlugin)

    def _resolver(_grp: str) -> tuple[_FakeEntryPoint, ...]:
        return (ep1, ep2)

    with pytest.raises(ValueError, match="Duplicate entry point"):
        load_entry_point_factories(
            API_PLUGIN_ENTRY_POINT_GROUP,
            ("demo",),
            entry_points_fn=_resolver,
        )


@pytest.mark.unit
def test_composite_discovery_catalog_delegates_in_order() -> None:
    composite = CompositeDiscoveryCatalog((_CatalogA(), _CatalogB()))
    assert composite.normalize_canonical_entity_type("widget") == "WIDGET"
    assert composite.normalize_canonical_entity_type("shipment") == "SHIPMENT"
    assert composite.normalize_canonical_entity_type("unknown") is None
    assert len(composite.fallback_entities_for_vendor("acme")) == 1
    assert len(composite.fallback_entities_for_vendor("globex")) == 1
    assert composite.fallback_entities_for_vendor("missing") == ()


@pytest.mark.unit
def test_compose_api_plugin_bundle_platform_only_includes_platform_connectors() -> None:
    bundle = compose_api_plugin_bundle(())
    assert bundle.plugin_names == ()
    assert bundle.connector_catalog == PLATFORM_CONNECTOR_CATALOG
    assert bundle.workflow_catalog == ()
    assert bundle.non_pii_workflow_types == frozenset()
    assert bundle.default_replay_workflow_name is None
    assert bundle.default_connection_sync_workflow_name is None


@pytest.mark.unit
def test_compose_api_plugin_bundle_merges_vertical_extensions() -> None:
    plugin = _StubApiPlugin(catalog=_CatalogA())
    assert isinstance(plugin, ApiSolutionPlugin)
    bundle = compose_api_plugin_bundle((plugin,))
    assert bundle.plugin_names == ("demo",)
    assert bundle.connector_catalog[0].vendor == "acme_erp"
    assert len(bundle.connector_catalog) == 1 + len(PLATFORM_CONNECTOR_CATALOG)
    assert "demo.SyncWorkflow" in bundle.non_pii_workflow_types
    assert "demo:execute" in bundle.capability_catalog
    assert "role_demo_exec" in bundle.role_definitions
    assert bundle.policy_type_registry.get("demo.rule") is not None
    assert bundle.discovery_catalog.normalize_canonical_entity_type("widget") == "WIDGET"
    assert bundle.default_replay_workflow_name == "demo.ReplayWorkflow"


@pytest.mark.unit
def test_compose_api_plugin_bundle_rejects_shadowing_platform_connector() -> None:
    plugin = _StubApiPlugin(vendor="kafka")
    with pytest.raises(ValueError, match="shadows built-in platform connector"):
        compose_api_plugin_bundle((plugin,))


@pytest.mark.unit
def test_compose_api_plugin_bundle_rejects_duplicate_workflow_type() -> None:
    p1 = _StubApiPlugin(
        name="a", vendor="v1", pipeline_id="p1", policy_type="a.rule", extra_cap="a:x"
    )
    p2 = _StubApiPlugin(
        name="b", vendor="v2", pipeline_id="p2", policy_type="b.rule", extra_cap="b:x"
    )
    with pytest.raises(ValueError, match="Duplicate workflow catalog entry"):
        compose_api_plugin_bundle((p1, p2))


@pytest.mark.unit
def test_load_api_plugins_rejects_mismatched_plugin_name() -> None:
    wrong_plugin = _StubApiPlugin(name="different")
    fake_ep = _FakeEntryPoint(
        "expected", "pkg:make", API_PLUGIN_ENTRY_POINT_GROUP, lambda: wrong_plugin
    )
    with pytest.raises(ValueError, match="mismatched name"):
        load_api_plugins(
            ("expected",),
            entry_points_fn=lambda _grp: (fake_ep,),
        )


@pytest.mark.unit
def test_load_worker_plugins_loads_protocol_conformant_plugin() -> None:
    fake_ep = _FakeEntryPoint(
        "demo",
        "pkg:make",
        WORKER_PLUGIN_ENTRY_POINT_GROUP,
        lambda: _StubWorkerPlugin(name="demo"),
    )
    plugins = load_worker_plugins(
        ("demo",),
        entry_points_fn=lambda _grp: (fake_ep,),
    )
    assert len(plugins) == 1
    assert isinstance(plugins[0], WorkerSolutionPlugin)
    assert plugins[0].name == "demo"


class _ConflictingCatalog:
    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        return "ALT_WIDGET" if raw_type.strip().lower() == "widget" else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        if vendor == "acme":
            return (
                DiscoveredEntitySchema(
                    name="alt_widgets", canonical_entity_type="ALT_WIDGET", primary_key="id"
                ),
            )
        return ()


@pytest.mark.unit
def test_composite_discovery_catalog_fails_closed_on_conflicting_normalization() -> None:
    composite = CompositeDiscoveryCatalog((_CatalogA(), _ConflictingCatalog()))
    with pytest.raises(ValueError, match="Conflicting discovery canonical entity normalizations"):
        composite.normalize_canonical_entity_type("widget")


@pytest.mark.unit
def test_composite_discovery_catalog_fails_closed_on_overlapping_vendor_fallback() -> None:
    composite = CompositeDiscoveryCatalog((_CatalogA(), _ConflictingCatalog()))
    with pytest.raises(ValueError, match="Multiple discovery catalogs claimed fallback schemas"):
        composite.fallback_entities_for_vendor("acme")


@pytest.mark.unit
def test_load_entry_point_factories_rejects_blank_entry_point_name() -> None:
    blank_ep = _FakeEntryPoint("   ", "pkg:make", API_PLUGIN_ENTRY_POINT_GROUP, _StubApiPlugin)
    with pytest.raises(ValueError, match="empty name"):
        load_entry_point_factories(
            API_PLUGIN_ENTRY_POINT_GROUP,
            ("demo",),
            entry_points_fn=lambda _grp: (blank_ep,),
        )


@pytest.mark.unit
def test_compose_api_plugin_bundle_platform_only_defaults_fail_closed() -> None:
    platform_only = compose_api_plugin_bundle(())
    assert platform_only.api_title == "Integrena Operations Cockpit API"
    assert "GENERIC" in platform_only.allowed_connection_categories
    assert "HES" not in platform_only.allowed_connection_categories
    assert platform_only.supported_canonical_entity_types == frozenset()
    assert platform_only.non_pii_delivery_source_ref_types == frozenset()


@pytest.mark.unit
def test_compose_api_plugin_bundle_single_plugin_applies_overrides() -> None:
    single = compose_api_plugin_bundle((_StubApiPlugin(name="demo"),))
    assert single.api_title == "Integrena Demo API"
    assert "DEMO_CAT" in single.allowed_connection_categories
    assert single.supported_canonical_entity_types == frozenset({"WIDGET"})
    assert single.non_pii_delivery_source_ref_types == frozenset({"WIDGET_BATCH"})


@pytest.mark.unit
def test_compose_api_plugin_bundle_multi_plugin_uses_neutral_platform_title() -> None:
    p1 = _StubApiPlugin(
        name="alpha",
        vendor="v_alpha",
        workflow_type="alpha.Workflow",
        pipeline_id="alpha_pipe",
        policy_type="alpha.rule",
        replay_wf="shared.Replay",
        sync_wf="shared.Sync",
        extra_cap="alpha:run",
    )
    p2 = _StubApiPlugin(
        name="beta",
        vendor="v_beta",
        workflow_type="beta.Workflow",
        pipeline_id="beta_pipe",
        policy_type="beta.rule",
        replay_wf="shared.Replay",
        sync_wf="shared.Sync",
        extra_cap="beta:run",
    )
    bundle = compose_api_plugin_bundle((p1, p2))
    assert bundle.api_title == "Integrena Operations Cockpit API"


@pytest.mark.unit
def test_compose_api_plugin_bundle_rejects_undeclared_connector_category() -> None:
    class _BadCategoryPlugin(_StubApiPlugin):
        def allowed_connection_categories(self) -> frozenset[str]:
            return frozenset({"OTHER"})

    with pytest.raises(ValueError, match="undeclared connection category"):
        compose_api_plugin_bundle((_BadCategoryPlugin(),))


@pytest.mark.unit
def test_compose_api_plugin_bundle_rejects_blank_webhook_command_workflow() -> None:
    class _BlankWebhookPlugin(_StubApiPlugin):
        def webhook_command_workflows(self) -> frozenset[str]:
            return frozenset({"   "})

    with pytest.raises(ValueError, match="invalid webhook command workflow"):
        compose_api_plugin_bundle((_BlankWebhookPlugin(),))


@pytest.mark.unit
def test_plugins_package_dir_lists_lazy_exports() -> None:
    names = dir(plugins_pkg)
    assert "ApiSolutionPlugin" in names
    assert "WorkerSolutionPlugin" in names
    with pytest.raises(AttributeError):
        plugins_pkg.__getattr__("NonExistentExport")
