"""Pure declarative module manifest contracts (zero FastAPI, worker, pubsub, or Alembic imports)."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

from authz import CapabilityDescriptor, RoleDefinitionDTO
from connections import PipelineGraphSpec
from policies import PolicyTypeDescriptor
from runtime._overlay_manifests import (
    CompositeFkOverlaySpec,
    ControlMigrationsManifest,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)
from seedwork import CallableRef
from temporal.contracts import StreamDispatchMode, WorkflowCatalogEntryDto, WorkflowTaskQueue

_MODULE_NAME_RE = re.compile(r"\A[a-z][a-z0-9_-]{0,63}\Z")
_TRIGGER_NAME_RE = re.compile(r"\A[a-z][a-z0-9_]{1,63}\Z")
_ENTITY_KEY_RE = re.compile(r"\A[a-z][a-z0-9_-]{0,63}\Z")
_MAX_TOPIC_OR_GROUP_LEN = 249
_EMPTY_MAPPINGS: Mapping[tuple[str, str], str] = MappingProxyType({})


def _validate_non_empty_bounded(value: str, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string, got {type(value).__name__}")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > _MAX_TOPIC_OR_GROUP_LEN:
        raise ValueError(
            f"{field_name} must be between 1 and {_MAX_TOPIC_OR_GROUP_LEN} non-whitespace chars."
        )
    return cleaned


@dataclass(frozen=True)
class EntityDefinition:
    """Metadata-only declaration of a normalized domain entity owned by a solution or app."""

    entity_key: str
    canonical_type: str
    label: str
    table_name: str | None = None
    pii_columns: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        clean_key = self.entity_key.strip().lower()
        if not clean_key or _ENTITY_KEY_RE.fullmatch(clean_key) is None:
            raise ValueError(
                f"Invalid EntityDefinition.entity_key '{self.entity_key}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        clean_canonical = self.canonical_type.strip().upper()
        if not clean_canonical:
            raise ValueError("EntityDefinition.canonical_type must be non-empty.")
        clean_label = self.label.strip()
        if not clean_label:
            raise ValueError("EntityDefinition.label must be non-empty.")
        clean_table = self.table_name.strip() if self.table_name is not None else None
        if clean_table == "":
            raise ValueError("EntityDefinition.table_name cannot be blank when provided.")
        clean_pii = frozenset(col.strip() for col in self.pii_columns if col.strip())
        object.__setattr__(self, "entity_key", clean_key)
        object.__setattr__(self, "canonical_type", clean_canonical)
        object.__setattr__(self, "label", clean_label)
        object.__setattr__(self, "table_name", clean_table)
        object.__setattr__(self, "pii_columns", clean_pii)


@dataclass(frozen=True)
class StreamTriggerSpec:
    """Declarative Pub/Sub stream-to-workflow binding declared on a ``ModuleManifest``."""

    trigger_name: str
    topic: str
    consumer_group: str
    workflow_type_name: str
    task_queue: WorkflowTaskQueue
    dispatch_mode: StreamDispatchMode = StreamDispatchMode.EXECUTE_SYNC
    max_batch_size: int = 1000
    max_batch_wait_ms: int = 200
    signal_name: str | None = None
    correlation_key_path: str | None = None
    fallback_correlation_key_paths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        normalized_name = self.trigger_name.strip().lower()
        if _TRIGGER_NAME_RE.fullmatch(normalized_name) is None:
            raise ValueError(
                f"Invalid stream trigger_name '{self.trigger_name}': "
                "must match [a-z][a-z0-9_]{1,63}."
            )
        clean_topic = _validate_non_empty_bounded(self.topic, field_name="topic")
        clean_group = _validate_non_empty_bounded(self.consumer_group, field_name="consumer_group")
        clean_wf = _validate_non_empty_bounded(
            self.workflow_type_name, field_name="workflow_type_name"
        )
        if not isinstance(self.task_queue, WorkflowTaskQueue):
            raise TypeError(
                f"task_queue must be a WorkflowTaskQueue, got {type(self.task_queue).__name__}"
            )
        if not isinstance(self.dispatch_mode, StreamDispatchMode):
            raise TypeError(
                f"dispatch_mode must be a StreamDispatchMode, got {type(self.dispatch_mode).__name__}"
            )
        if isinstance(self.max_batch_size, bool) or self.max_batch_size < 1:
            raise ValueError("max_batch_size must be an integer >= 1.")
        if isinstance(self.max_batch_wait_ms, bool) or self.max_batch_wait_ms < 1:
            raise ValueError("max_batch_wait_ms must be an integer >= 1.")

        clean_signal: str | None = None
        clean_corr_path: str | None = None
        clean_fallbacks: tuple[str, ...] = ()
        if self.dispatch_mode is StreamDispatchMode.SIGNAL_WORKFLOW:
            if (
                self.signal_name is None
                or not isinstance(self.signal_name, str)
                or not self.signal_name.strip()
            ):
                raise ValueError(
                    "signal_name must be a non-empty string when dispatch_mode is SIGNAL_WORKFLOW."
                )
            if (
                self.correlation_key_path is None
                or not isinstance(self.correlation_key_path, str)
                or not self.correlation_key_path.strip()
            ):
                raise ValueError(
                    "correlation_key_path must be a non-empty string when dispatch_mode is SIGNAL_WORKFLOW."
                )
            clean_signal = _validate_non_empty_bounded(self.signal_name, field_name="signal_name")
            clean_corr_path = _validate_non_empty_bounded(
                self.correlation_key_path, field_name="correlation_key_path"
            )
            if isinstance(
                self.fallback_correlation_key_paths, (str, bytes, bytearray)
            ) or not isinstance(self.fallback_correlation_key_paths, Sequence):
                raise TypeError(
                    "fallback_correlation_key_paths must be a Sequence of field path strings, "
                    f"got {type(self.fallback_correlation_key_paths).__name__}"
                )
            clean_fallbacks = tuple(
                _validate_non_empty_bounded(p, field_name="fallback_correlation_key_paths")
                for p in self.fallback_correlation_key_paths
            )
        elif (
            self.signal_name is not None
            or self.correlation_key_path is not None
            or self.fallback_correlation_key_paths
        ):
            raise ValueError(
                "signal_name, correlation_key_path, and fallback_correlation_key_paths are "
                "only valid when dispatch_mode is SIGNAL_WORKFLOW."
            )

        object.__setattr__(self, "trigger_name", normalized_name)
        object.__setattr__(self, "topic", clean_topic)
        object.__setattr__(self, "consumer_group", clean_group)
        object.__setattr__(self, "workflow_type_name", clean_wf)
        object.__setattr__(self, "signal_name", clean_signal)
        object.__setattr__(self, "correlation_key_path", clean_corr_path)
        object.__setattr__(self, "fallback_correlation_key_paths", clean_fallbacks)


@dataclass(frozen=True)
class ModuleManifest:
    """Container-safe declarative manifest for one pluggable solution or SaaS app."""

    name: str
    display_title: str | None = None
    entities: tuple[EntityDefinition, ...] = ()
    source_entity_mappings: Mapping[tuple[str, str], str] = field(
        default_factory=lambda: _EMPTY_MAPPINGS
    )
    allowed_connection_categories: frozenset[str] = frozenset()
    non_pii_delivery_source_ref_types: frozenset[str] = frozenset()
    workflows: tuple[WorkflowCatalogEntryDto, ...] = ()
    webhook_command_workflows: frozenset[str] = frozenset()
    passthrough_modules: tuple[str, ...] = ()
    stream_triggers: tuple[StreamTriggerSpec, ...] = ()
    pipeline_specs: tuple[PipelineGraphSpec, ...] = ()
    policy_type_descriptors: tuple[PolicyTypeDescriptor, ...] = ()
    capability_descriptors: tuple[CapabilityDescriptor, ...] = ()
    role_definitions: tuple[RoleDefinitionDTO, ...] = ()
    egress_connection_categories: frozenset[str] = frozenset()
    default_replay_workflow_name: str | None = None
    default_connection_sync_workflow_name: str | None = None
    api_module_factory: CallableRef | None = None
    worker_module_factory: CallableRef | None = None
    tables_loader: CallableRef | None = None
    migrations_dir: Path | None = None
    tenant_overlay_specs: tuple[TenantTableOverlaySpec, ...] = ()

    def __post_init__(self) -> None:
        clean_name = self.name.strip().lower()
        if not clean_name or _MODULE_NAME_RE.fullmatch(clean_name) is None:
            raise ValueError(
                f"Invalid ModuleManifest.name '{self.name}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        clean_title: str | None = None
        if self.display_title is not None:
            clean_title = self.display_title.strip()
            if not clean_title:
                raise ValueError(f"Module '{clean_name}' declared an empty display_title.")

        seen_entity_keys: set[str] = set()
        for entity in self.entities:
            if entity.entity_key in seen_entity_keys:
                raise ValueError(
                    f"Module '{clean_name}' declared duplicate entity_key '{entity.entity_key}'."
                )
            seen_entity_keys.add(entity.entity_key)

        seen_triggers: set[str] = set()
        for trigger in self.stream_triggers:
            if trigger.trigger_name in seen_triggers:
                raise ValueError(
                    f"Module '{clean_name}' declared duplicate stream trigger "
                    f"'{trigger.trigger_name}'."
                )
            seen_triggers.add(trigger.trigger_name)

        norm_mappings: dict[tuple[str, str], str] = {}
        for (raw_vendor, raw_entity), raw_canonical in self.source_entity_mappings.items():
            v_key = raw_vendor.strip().lower()
            e_key = raw_entity.strip()
            c_val = raw_canonical.strip().upper()
            if not v_key or not e_key or not c_val:
                raise ValueError(
                    f"Module '{clean_name}' has empty key/value in source_entity_mappings."
                )
            norm_mappings[(v_key, e_key)] = c_val

        object.__setattr__(self, "name", clean_name)
        object.__setattr__(self, "display_title", clean_title)
        object.__setattr__(self, "source_entity_mappings", MappingProxyType(norm_mappings))
        object.__setattr__(
            self,
            "allowed_connection_categories",
            frozenset(c.strip().upper() for c in self.allowed_connection_categories if c.strip()),
        )
        object.__setattr__(
            self,
            "non_pii_delivery_source_ref_types",
            frozenset(
                r.strip().upper() for r in self.non_pii_delivery_source_ref_types if r.strip()
            ),
        )
        object.__setattr__(
            self,
            "egress_connection_categories",
            frozenset(c.strip().upper() for c in self.egress_connection_categories if c.strip()),
        )

    @property
    def supported_canonical_entity_types(self) -> frozenset[str]:
        return frozenset(entity.canonical_type for entity in self.entities)


@dataclass(frozen=True)
class TenancyManifest:
    """Declarative entry-point manifest registered via ``integrena.tenancy``."""

    name: str
    api_tenancy_factory: CallableRef | None = None
    worker_tenancy_factory: CallableRef | None = None
    module_overlay_factory: CallableRef | None = None
    control_migrations_dir: Path | None = None
    tenant_rls_migrations_dir: Path | None = None

    def __post_init__(self) -> None:
        clean_name = self.name.strip().lower()
        if not clean_name or _MODULE_NAME_RE.fullmatch(clean_name) is None:
            raise ValueError(
                f"Invalid TenancyManifest.name '{self.name}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        object.__setattr__(self, "name", clean_name)


__all__ = [
    "CompositeFkOverlaySpec",
    "ControlMigrationsManifest",
    "EntityDefinition",
    "ModuleManifest",
    "ScopedPartialIndexOverlaySpec",
    "ScopedUniqueOverlaySpec",
    "StreamTriggerSpec",
    "TenancyManifest",
    "TenantTableOverlaySpec",
]
