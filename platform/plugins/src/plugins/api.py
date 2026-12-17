"""Container-isolated API Solution Plugin Protocol, bundle composer, and entry-point loader."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol, runtime_checkable

from authz import (
    CapabilityDescriptor,
    RoleDefinitionDTO,
    merge_capability_catalog,
    merge_role_definitions,
)
from connections import (
    PLATFORM_CONNECTOR_CATALOG,
    ConnectorCatalogItemDto,
    DiscoveredEntitySchema,
    EntityDiscoveryCatalogPort,
    PipelineGraphSpec,
    PlatformConnectionCategory,
)
from plugins.loader import (
    API_PLUGIN_ENTRY_POINT_GROUP,
    EntryPointPort,
    load_entry_point_factories,
)
from policies import PolicyTypeDescriptor, PolicyTypeRegistry
from temporal.contracts import WorkflowCatalogEntryDto

DEFAULT_API_TITLE = "Integrena Operations Cockpit API"
_PLATFORM_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in PlatformConnectionCategory
)


class CompositeDiscoveryCatalog(EntityDiscoveryCatalogPort):
    """Composes vertical EntityDiscoveryCatalogPort implementations with fail-closed conflict checks."""

    def __init__(self, catalogs: Sequence[EntityDiscoveryCatalogPort] = ()) -> None:
        self._catalogs: tuple[EntityDiscoveryCatalogPort, ...] = tuple(catalogs)

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        matched: set[str] = set()
        for catalog in self._catalogs:
            normalized = catalog.normalize_canonical_entity_type(raw_type)
            if normalized is None:
                continue
            clean = normalized.strip()
            if not clean or clean != normalized:
                raise ValueError(
                    f"Discovery catalog returned invalid canonical entity normalization "
                    f"{normalized!r} for {raw_type!r}."
                )
            matched.add(clean)
        if len(matched) > 1:
            raise ValueError(
                f"Conflicting discovery canonical entity normalizations for {raw_type!r}: "
                f"{sorted(matched)}."
            )
        return next(iter(matched)) if matched else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        matched_fallbacks: list[tuple[DiscoveredEntitySchema, ...]] = []
        for catalog in self._catalogs:
            fallback = catalog.fallback_entities_for_vendor(vendor)
            if fallback:
                matched_fallbacks.append(fallback)
        if len(matched_fallbacks) > 1:
            raise ValueError(
                f"Multiple discovery catalogs claimed fallback schemas for vendor {vendor!r}."
            )
        return matched_fallbacks[0] if matched_fallbacks else ()


@runtime_checkable
class ApiSolutionPlugin(Protocol):
    """Vertical solution plugin loaded by the pure-HTTP API container (zero worker/pubsub deps)."""

    @property
    def name(self) -> str: ...

    def display_title(self) -> str | None: ...

    def connector_catalog(self) -> tuple[ConnectorCatalogItemDto, ...]: ...

    def allowed_connection_categories(self) -> frozenset[str]: ...

    def supported_canonical_entity_types(self) -> frozenset[str]: ...

    def non_pii_delivery_source_ref_types(self) -> frozenset[str]: ...

    def workflow_catalog(self) -> tuple[WorkflowCatalogEntryDto, ...]: ...

    def webhook_command_workflows(self) -> frozenset[str]: ...

    def pipeline_specs(self) -> tuple[PipelineGraphSpec, ...]: ...

    def discovery_catalog(self) -> EntityDiscoveryCatalogPort | None: ...

    def policy_type_descriptors(self) -> tuple[PolicyTypeDescriptor, ...]: ...

    def capability_descriptors(self) -> tuple[CapabilityDescriptor, ...]: ...

    def role_definitions(self) -> tuple[RoleDefinitionDTO, ...]: ...

    def default_replay_workflow_name(self) -> str | None: ...

    def default_connection_sync_workflow_name(self) -> str | None: ...


@dataclass(frozen=True)
class ApiPluginBundle:
    """Immutable merged API catalogs and registries composed from all enabled solution plugins."""

    plugin_names: tuple[str, ...]
    connector_catalog: tuple[ConnectorCatalogItemDto, ...]
    workflow_catalog: tuple[WorkflowCatalogEntryDto, ...]
    workflow_catalog_by_type: Mapping[str, WorkflowCatalogEntryDto]
    non_pii_workflow_types: frozenset[str]
    webhook_command_workflows: frozenset[str]
    pipeline_specs: tuple[PipelineGraphSpec, ...]
    discovery_catalog: EntityDiscoveryCatalogPort
    policy_type_registry: PolicyTypeRegistry
    capability_catalog: Mapping[str, CapabilityDescriptor]
    role_definitions: Mapping[str, RoleDefinitionDTO]
    api_title: str = DEFAULT_API_TITLE
    allowed_connection_categories: frozenset[str] = field(
        default_factory=lambda: _PLATFORM_CONNECTION_CATEGORIES
    )
    supported_canonical_entity_types: frozenset[str] = frozenset()
    non_pii_delivery_source_ref_types: frozenset[str] = frozenset()
    default_replay_workflow_name: str | None = None
    default_connection_sync_workflow_name: str | None = None


def compose_api_plugin_bundle(plugins: Sequence[ApiSolutionPlugin] = ()) -> ApiPluginBundle:
    """Compose an immutable ApiPluginBundle from zero or more ApiSolutionPlugin instances."""
    seen_plugins: set[str] = set()
    plugin_names: list[str] = []
    plugin_titles: list[str] = []

    seen_vendors: set[str] = set()
    connector_items: list[ConnectorCatalogItemDto] = []
    allowed_categories: set[str] = set(_PLATFORM_CONNECTION_CATEGORIES)
    supported_entities: set[str] = set()
    non_pii_delivery_types: set[str] = set()

    workflow_by_type: dict[str, WorkflowCatalogEntryDto] = {}
    workflow_items: list[WorkflowCatalogEntryDto] = []

    webhook_workflows: set[str] = set()

    seen_pipelines: set[str] = set()
    pipeline_items: list[PipelineGraphSpec] = []

    discovery_catalogs: list[EntityDiscoveryCatalogPort] = []
    policy_registry = PolicyTypeRegistry()
    extra_caps: list[CapabilityDescriptor] = []
    extra_roles: list[RoleDefinitionDTO] = []

    default_replay_wf: str | None = None
    default_sync_wf: str | None = None

    for plugin in plugins:
        clean_name = plugin.name.strip().lower()
        if not clean_name:
            raise ValueError("ApiSolutionPlugin.name must be non-empty.")
        if clean_name in seen_plugins:
            raise ValueError(f"Duplicate ApiSolutionPlugin '{clean_name}'.")
        seen_plugins.add(clean_name)
        plugin_names.append(clean_name)

        raw_title = plugin.display_title()
        if raw_title is not None:
            clean_title = raw_title.strip()
            if not clean_title:
                raise ValueError(f"Plugin '{clean_name}' returned an empty display_title.")
            plugin_titles.append(clean_title)

        for raw_category in plugin.allowed_connection_categories():
            clean_category = raw_category.strip().upper()
            if not clean_category:
                raise ValueError(f"Plugin '{clean_name}' registered an empty connection category.")
            allowed_categories.add(clean_category)

        for raw_entity in plugin.supported_canonical_entity_types():
            clean_entity = raw_entity.strip().upper()
            if not clean_entity:
                raise ValueError(
                    f"Plugin '{clean_name}' registered an empty canonical entity type."
                )
            supported_entities.add(clean_entity)

        for raw_ref_type in plugin.non_pii_delivery_source_ref_types():
            clean_ref = raw_ref_type.strip().upper()
            if not clean_ref:
                raise ValueError(
                    f"Plugin '{clean_name}' registered an empty non-PII delivery source_ref_type."
                )
            non_pii_delivery_types.add(clean_ref)

        for conn_item in plugin.connector_catalog():
            vendor_key = conn_item.vendor.strip().lower()
            if not vendor_key:
                raise ValueError(f"Plugin '{clean_name}' registered connector with empty vendor.")
            if not conn_item.category.strip():
                raise ValueError(
                    f"Plugin '{clean_name}' registered connector '{vendor_key}' with empty category."
                )
            if vendor_key in seen_vendors:
                raise ValueError(f"Duplicate connector catalog vendor '{vendor_key}'.")
            seen_vendors.add(vendor_key)
            connector_items.append(conn_item)

        for wf_item in plugin.workflow_catalog():
            wf_key = wf_item.workflow_type.strip()
            if not wf_key or wf_key != wf_item.workflow_type:
                raise ValueError(
                    f"Plugin '{clean_name}' registered invalid workflow_type "
                    f"{wf_item.workflow_type!r}."
                )
            if wf_key in workflow_by_type:
                raise ValueError(f"Duplicate workflow catalog entry '{wf_key}'.")
            workflow_by_type[wf_key] = wf_item
            workflow_items.append(wf_item)

        for allowed_wf in plugin.webhook_command_workflows():
            clean_allowed = allowed_wf.strip()
            if not clean_allowed or clean_allowed != allowed_wf:
                raise ValueError(
                    f"Plugin '{clean_name}' registered invalid webhook command workflow "
                    f"{allowed_wf!r}."
                )
            if clean_allowed in webhook_workflows:
                raise ValueError(f"Duplicate webhook command workflow '{clean_allowed}'.")
            webhook_workflows.add(clean_allowed)

        for pipe_spec in plugin.pipeline_specs():
            pipe_id = pipe_spec.pipeline_id.strip()
            if not pipe_id:
                raise ValueError(f"Plugin '{clean_name}' registered empty pipeline_id.")
            if pipe_id in seen_pipelines:
                raise ValueError(f"Duplicate pipeline_id '{pipe_id}'.")
            seen_pipelines.add(pipe_id)
            pipeline_items.append(pipe_spec)

        disc = plugin.discovery_catalog()
        if disc is not None:
            discovery_catalogs.append(disc)

        for descriptor in plugin.policy_type_descriptors():
            policy_registry.register(descriptor)

        extra_caps.extend(plugin.capability_descriptors())
        extra_roles.extend(plugin.role_definitions())

        replay_wf = plugin.default_replay_workflow_name()
        if replay_wf is not None:
            clean_replay = replay_wf.strip()
            if not clean_replay:
                raise ValueError(
                    f"Plugin '{clean_name}' returned an empty default_replay_workflow_name."
                )
            if default_replay_wf is not None and default_replay_wf != clean_replay:
                raise ValueError(
                    f"Conflicting default replay workflow names: "
                    f"'{default_replay_wf}' vs '{clean_replay}'."
                )
            default_replay_wf = clean_replay

        sync_wf = plugin.default_connection_sync_workflow_name()
        if sync_wf is not None:
            clean_sync = sync_wf.strip()
            if not clean_sync:
                raise ValueError(
                    f"Plugin '{clean_name}' returned an empty default_connection_sync_workflow_name."
                )
            if default_sync_wf is not None and default_sync_wf != clean_sync:
                raise ValueError(
                    f"Conflicting default connection sync workflow names: "
                    f"'{default_sync_wf}' vs '{clean_sync}'."
                )
            default_sync_wf = clean_sync

    for conn_item in connector_items:
        clean_cat = conn_item.category.strip().upper()
        if clean_cat not in allowed_categories:
            raise ValueError(
                f"Connector catalog vendor '{conn_item.vendor}' uses undeclared connection "
                f"category '{clean_cat}' (allowed: {sorted(allowed_categories)})."
            )

    for platform_item in PLATFORM_CONNECTOR_CATALOG:
        vendor_key = platform_item.vendor.strip().lower()
        if vendor_key in seen_vendors:
            raise ValueError(
                f"Solution plugin vendor '{vendor_key}' shadows built-in platform connector."
            )
        seen_vendors.add(vendor_key)
        connector_items.append(platform_item)

    merged_caps = merge_capability_catalog(tuple(extra_caps))
    merged_roles = merge_role_definitions(tuple(extra_roles), capability_catalog=merged_caps)

    non_pii = frozenset(
        wf_key for wf_key, item in workflow_by_type.items() if not item.contains_pii
    )
    resolved_title = (
        plugin_titles[0]
        if len(plugin_names) == 1 and len(plugin_titles) == 1
        else DEFAULT_API_TITLE
    )
    return ApiPluginBundle(
        plugin_names=tuple(plugin_names),
        connector_catalog=tuple(connector_items),
        workflow_catalog=tuple(workflow_items),
        workflow_catalog_by_type=MappingProxyType(workflow_by_type),
        non_pii_workflow_types=non_pii,
        webhook_command_workflows=frozenset(webhook_workflows),
        pipeline_specs=tuple(pipeline_items),
        discovery_catalog=CompositeDiscoveryCatalog(discovery_catalogs),
        policy_type_registry=policy_registry,
        capability_catalog=merged_caps,
        role_definitions=merged_roles,
        api_title=resolved_title,
        allowed_connection_categories=frozenset(allowed_categories),
        supported_canonical_entity_types=frozenset(supported_entities),
        non_pii_delivery_source_ref_types=frozenset(non_pii_delivery_types),
        default_replay_workflow_name=default_replay_wf,
        default_connection_sync_workflow_name=default_sync_wf,
    )


def load_api_plugins(
    enabled_solutions: Sequence[str],
    *,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> tuple[ApiSolutionPlugin, ...]:
    """Instantiate all requested API solution plugins via PEP 621 entry points."""
    factories = load_entry_point_factories(
        API_PLUGIN_ENTRY_POINT_GROUP,
        enabled_solutions,
        entry_points_fn=entry_points_fn,
    )
    loaded: list[ApiSolutionPlugin] = []
    for requested_name, factory in factories:
        plugin = factory()
        if not isinstance(plugin, ApiSolutionPlugin):
            raise TypeError(
                f"API plugin entry point '{requested_name}' returned {type(plugin).__name__}, "
                "which does not satisfy ApiSolutionPlugin."
            )
        if plugin.name.strip().lower() != requested_name:
            raise ValueError(
                f"API plugin entry point '{requested_name}' declared mismatched name "
                f"'{plugin.name}'."
            )
        loaded.append(plugin)
    return tuple(loaded)
