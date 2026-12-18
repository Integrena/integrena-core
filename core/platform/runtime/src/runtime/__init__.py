"""Pure, container-safe runtime manifest and entry-point loader exports.

NOTE: ``runtime.catalog``, ``runtime.api``, ``runtime.worker``, and ``runtime.migrate`` are
intentionally NOT re-exported here so importing ``runtime`` never pulls ``connectors``,
FastAPI/HTTP adapters, worker SDKs, or Alembic.
"""

from __future__ import annotations

from runtime.loader import (
    MODULE_ENTRY_POINT_GROUP,
    TENANCY_ENTRY_POINT_GROUP,
    CallableRef,
    EntryPointPort,
    load_entry_point_factories,
    load_module_manifests,
    load_tenancy_manifest,
    resolve_callable_ref,
)
from runtime.manifest import (
    EntityDefinition,
    ModuleManifest,
    StreamTriggerSpec,
    TenancyManifest,
)

__all__ = [
    "MODULE_ENTRY_POINT_GROUP",
    "TENANCY_ENTRY_POINT_GROUP",
    "CallableRef",
    "EntityDefinition",
    "EntryPointPort",
    "ModuleManifest",
    "StreamTriggerSpec",
    "TenancyManifest",
    "load_entry_point_factories",
    "load_module_manifests",
    "load_tenancy_manifest",
    "resolve_callable_ref",
]
