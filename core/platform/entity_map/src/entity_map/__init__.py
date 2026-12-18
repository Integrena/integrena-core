"""Platform Global Entity Map (GEM) cross-system identifier crosswalk capability."""

from entity_map.adapters import (
    DatabaseProviderGlobalEntityMapRepository,
    SqlAlchemyGlobalEntityMapRepository,
    apply_gem_reassignment,
    apply_gem_sync_update,
    build_gem_by_canonical_stmt,
    build_gem_by_external_stmt,
    build_gem_insert_stmt,
    build_gem_list_stmt,
    build_lock_gem_stmt,
    gem_conflict_error,
    gem_entry_to_domain,
    gem_entry_to_record,
    gem_not_found_error,
    validate_gem_upsert,
)
from entity_map.domain import EntityMapIdPrefix, GlobalEntityMapEntry
from entity_map.models import GlobalEntityMapRecord
from entity_map.ports import GlobalEntityMapRepositoryPort

__all__ = [
    "DatabaseProviderGlobalEntityMapRepository",
    "EntityMapIdPrefix",
    "GlobalEntityMapEntry",
    "GlobalEntityMapRecord",
    "GlobalEntityMapRepositoryPort",
    "SqlAlchemyGlobalEntityMapRepository",
    "apply_gem_reassignment",
    "apply_gem_sync_update",
    "build_gem_by_canonical_stmt",
    "build_gem_by_external_stmt",
    "build_gem_insert_stmt",
    "build_gem_list_stmt",
    "build_lock_gem_stmt",
    "gem_conflict_error",
    "gem_entry_to_domain",
    "gem_entry_to_record",
    "gem_not_found_error",
    "validate_gem_upsert",
]
