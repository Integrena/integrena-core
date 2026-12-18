"""Pure, immutable API catalog composer merging common core/connectors + enabled ModuleManifests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType

from authz import (
    CapabilityDescriptor,
    RoleDefinitionDTO,
    merge_capability_catalog,
    merge_role_definitions,
)
from connections import (
    ConnectorCatalogItemDto,
    EntityDiscoveryCatalogPort,
    ManifestDiscoveryCatalog,
    PipelineGraphSpec,
    PlatformConnectionCategory,
)
from policies import PolicyTypeRegistry
from runtime.manifest import EntityDefinition, ModuleManifest
from temporal.contracts import WorkflowCatalogEntryDto

DEFAULT_API_TITLE = "Integrena Operations Cockpit API"
_PLATFORM_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in PlatformConnectionCategory
)


@dataclass(frozen=True)
class ApiModuleCatalog:
    """Immutable merged API catalogs and registries composed from built-in connectors + modules."""

    module_names: tuple[str, ...]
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
    entities: tuple[EntityDefinition, ...] = ()
    api_title: str = DEFAULT_API_TITLE
    allowed_connection_categories: frozenset[str] = field(
        default_factory=lambda: _PLATFORM_CONNECTION_CATEGORIES
    )
    supported_canonical_entity_types: frozenset[str] = frozenset()
    non_pii_delivery_source_ref_types: frozenset[str] = frozenset()
    default_replay_workflow_name: str | None = None
    default_connection_sync_workflow_name: str | None = None


def compose_api_module_catalog(
    manifests: Sequence[ModuleManifest] = (),
    *,
    connector_items: Sequence[ConnectorCatalogItemDto] = (),
) -> ApiModuleCatalog:
    """Compose an immutable ``ApiModuleCatalog`` from injected connector items + enabled modules."""
    normalized_connectors = tuple(connector_items)

    seen_modules: set[str] = set()
    module_names: list[str] = []
    module_titles: list[str] = []

    allowed_categories: set[str] = set(_PLATFORM_CONNECTION_CATEGORIES) | {
        item.category.strip().upper() for item in connector_items if item.category.strip()
    }
    supported_entities: set[str] = set()
    all_entities: list[EntityDefinition] = []
    seen_entity_keys: set[str] = set()
    source_mappings: dict[tuple[str, str], str] = {}
    non_pii_delivery_types: set[str] = set()

    workflow_by_type: dict[str, WorkflowCatalogEntryDto] = {}
    workflow_items: list[WorkflowCatalogEntryDto] = []
    webhook_workflows: set[str] = set()

    seen_pipelines: set[str] = set()
    pipeline_items: list[PipelineGraphSpec] = []

    policy_registry = PolicyTypeRegistry()
    extra_caps: list[CapabilityDescriptor] = []
    extra_roles: list[RoleDefinitionDTO] = []

    default_replay_wf: str | None = None
    default_sync_wf: str | None = None

    for manifest in manifests:
        clean_name = manifest.name
        if clean_name in seen_modules:
            raise ValueError(f"Duplicate ModuleManifest '{clean_name}'.")
        seen_modules.add(clean_name)
        module_names.append(clean_name)

        if manifest.display_title is not None:
            module_titles.append(manifest.display_title)

        allowed_categories.update(manifest.allowed_connection_categories)
        non_pii_delivery_types.update(manifest.non_pii_delivery_source_ref_types)

        for entity in manifest.entities:
            if entity.entity_key in seen_entity_keys:
                raise ValueError(
                    f"Duplicate EntityDefinition entity_key '{entity.entity_key}' "
                    f"registered by module '{clean_name}'."
                )
            seen_entity_keys.add(entity.entity_key)
            all_entities.append(entity)
            supported_entities.add(entity.canonical_type)

        for map_key, canonical_val in manifest.source_entity_mappings.items():
            if map_key in source_mappings and source_mappings[map_key] != canonical_val:
                raise ValueError(
                    f"Conflicting source_entity_mappings for {map_key}: "
                    f"'{source_mappings[map_key]}' vs '{canonical_val}'."
                )
            source_mappings[map_key] = canonical_val

        for wf_item in manifest.workflows:
            wf_key = wf_item.workflow_type.strip()
            if not wf_key or wf_key != wf_item.workflow_type:
                raise ValueError(
                    f"Module '{clean_name}' registered invalid workflow_type "
                    f"{wf_item.workflow_type!r}."
                )
            if wf_key in workflow_by_type:
                raise ValueError(f"Duplicate workflow catalog entry '{wf_key}'.")
            workflow_by_type[wf_key] = wf_item
            workflow_items.append(wf_item)

        for allowed_wf in manifest.webhook_command_workflows:
            clean_allowed = allowed_wf.strip()
            if not clean_allowed or clean_allowed != allowed_wf:
                raise ValueError(
                    f"Module '{clean_name}' registered invalid webhook command workflow "
                    f"{allowed_wf!r}."
                )
            if clean_allowed in webhook_workflows:
                raise ValueError(f"Duplicate webhook command workflow '{clean_allowed}'.")
            webhook_workflows.add(clean_allowed)

        for pipe_spec in manifest.pipeline_specs:
            pipe_id = pipe_spec.pipeline_id.strip()
            if not pipe_id:
                raise ValueError(f"Module '{clean_name}' registered empty pipeline_id.")
            if pipe_id in seen_pipelines:
                raise ValueError(f"Duplicate pipeline_id '{pipe_id}'.")
            seen_pipelines.add(pipe_id)
            pipeline_items.append(pipe_spec)

        for descriptor in manifest.policy_type_descriptors:
            policy_registry.register(descriptor)

        extra_caps.extend(manifest.capability_descriptors)
        extra_roles.extend(manifest.role_definitions)

        if manifest.default_replay_workflow_name is not None:
            clean_replay = manifest.default_replay_workflow_name.strip()
            if not clean_replay:
                raise ValueError(
                    f"Module '{clean_name}' declared an empty default_replay_workflow_name."
                )
            if default_replay_wf is not None and default_replay_wf != clean_replay:
                raise ValueError(
                    f"Conflicting default replay workflow names: "
                    f"'{default_replay_wf}' vs '{clean_replay}'."
                )
            default_replay_wf = clean_replay

        if manifest.default_connection_sync_workflow_name is not None:
            clean_sync = manifest.default_connection_sync_workflow_name.strip()
            if not clean_sync:
                raise ValueError(
                    f"Module '{clean_name}' declared an empty default_connection_sync_workflow_name."
                )
            if default_sync_wf is not None and default_sync_wf != clean_sync:
                raise ValueError(
                    f"Conflicting default connection sync workflow names: "
                    f"'{default_sync_wf}' vs '{clean_sync}'."
                )
            default_sync_wf = clean_sync

    merged_caps = merge_capability_catalog(tuple(extra_caps))
    merged_roles = merge_role_definitions(tuple(extra_roles), capability_catalog=merged_caps)

    non_pii = frozenset(
        wf_key for wf_key, item in workflow_by_type.items() if not item.contains_pii
    )
    resolved_title = (
        module_titles[0]
        if len(module_names) == 1 and len(module_titles) == 1
        else DEFAULT_API_TITLE
    )
    discovery_catalog = ManifestDiscoveryCatalog(
        normalized_connectors,
        canonical_entity_types=frozenset(supported_entities),
        source_entity_mappings=source_mappings,
    )
    return ApiModuleCatalog(
        module_names=tuple(module_names),
        connector_catalog=normalized_connectors,
        workflow_catalog=tuple(workflow_items),
        workflow_catalog_by_type=MappingProxyType(workflow_by_type),
        non_pii_workflow_types=non_pii,
        webhook_command_workflows=frozenset(webhook_workflows),
        pipeline_specs=tuple(pipeline_items),
        discovery_catalog=discovery_catalog,
        policy_type_registry=policy_registry,
        capability_catalog=merged_caps,
        role_definitions=merged_roles,
        entities=tuple(all_entities),
        api_title=resolved_title,
        allowed_connection_categories=frozenset(allowed_categories),
        supported_canonical_entity_types=frozenset(supported_entities),
        non_pii_delivery_source_ref_types=frozenset(non_pii_delivery_types),
        default_replay_workflow_name=default_replay_wf,
        default_connection_sync_workflow_name=default_sync_wf,
    )


def empty_api_module_catalog() -> ApiModuleCatalog:
    """Return an empty platform ``ApiModuleCatalog`` with zero connector or module entries."""
    return compose_api_module_catalog(())


__all__ = [
    "DEFAULT_API_TITLE",
    "ApiModuleCatalog",
    "compose_api_module_catalog",
    "empty_api_module_catalog",
]
