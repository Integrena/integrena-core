"""Pure, container-safe runtime manifest and entry-point loader exports.

NOTE: ``runtime.catalog``, ``runtime.api``, ``runtime.worker``, and ``runtime.migrate`` are
intentionally NOT re-exported here so importing ``runtime`` never pulls ``connectors``,
FastAPI/HTTP adapters, worker SDKs, or Alembic.
"""

from __future__ import annotations

from runtime.loader import (
    CONTROL_MIGRATIONS_ENTRY_POINT_GROUP,
    MODULE_ENTRY_POINT_GROUP,
    TENANCY_ENTRY_POINT_GROUP,
    CallableRef,
    EntryPointPort,
    load_control_migration_manifests,
    load_entry_point_factories,
    load_module_manifests,
    load_tenancy_manifest,
    resolve_callable_ref,
)
from runtime.manifest import (
    CompositeFkOverlaySpec,
    ControlMigrationsManifest,
    EntityDefinition,
    ModuleManifest,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    StreamTriggerSpec,
    TenancyManifest,
    TenantTableOverlaySpec,
)

__all__ = [
    "CONTROL_MIGRATIONS_ENTRY_POINT_GROUP",
    "MODULE_ENTRY_POINT_GROUP",
    "TENANCY_ENTRY_POINT_GROUP",
    "CallableRef",
    "CompositeFkOverlaySpec",
    "ControlMigrationsManifest",
    "EntityDefinition",
    "EntryPointPort",
    "ModuleManifest",
    "ScopedPartialIndexOverlaySpec",
    "ScopedUniqueOverlaySpec",
    "StreamTriggerSpec",
    "TenancyManifest",
    "TenantTableOverlaySpec",
    "load_control_migration_manifests",
    "load_entry_point_factories",
    "load_module_manifests",
    "load_tenancy_manifest",
    "resolve_callable_ref",
]
