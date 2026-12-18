"""Declarative table, unique constraint, and composite FK specs for PG16 multi-tenant RLS."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ScopedUniqueConstraintSpec:
    """Natural-key UniqueConstraint rebuilt under ``(tenant_id, *columns)`` with identical name."""

    table: str
    constraint_name: str
    columns: tuple[str, ...]


@dataclass(frozen=True)
class ScopedPartialUniqueIndexSpec:
    """Partial unique index rebuilt under ``(tenant_id, *columns)`` preserving predicate."""

    table: str
    index_name: str
    columns: tuple[str, ...]
    where_sql: str


@dataclass(frozen=True)
class CompositeForeignKeySpec:
    """Single-column FK upgraded to composite ``(tenant_id, fk_column)`` FK."""

    table: str
    fk_column: str
    parent_table: str
    parent_column: str = "id"
    on_delete_sql: str = "CASCADE"

    @property
    def composite_name(self) -> str:
        return f"fk_{self.table}_tenant_{self.fk_column}"


PLATFORM_TENANT_TABLES: tuple[str, ...] = (
    "delivery_ledger",
    "audit_log",
    "trace_events",
    "replay_ledger",
    "raw_event_audit",
    "global_entity_map",
    "connections",
    "connection_entities",
    "sync_runs",
    "connection_oauth_tokens",
    "notification_routes",
    "notification_templates",
    "notification_cooldown_buckets",
    "notification_records",
    "notification_deliveries",
    "notification_inbox_states",
    "notification_user_preferences",
    "webhook_endpoints",
    "webhook_event_routes",
    "policies",
)

PLATFORM_SCOPED_UNIQUE_CONSTRAINTS: tuple[ScopedUniqueConstraintSpec, ...] = (
    ScopedUniqueConstraintSpec(
        "delivery_ledger", "uq_delivery_ledger_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueConstraintSpec(
        "replay_ledger", "uq_replay_ledger_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueConstraintSpec(
        "global_entity_map",
        "uq_gem_external_lookup",
        ("entity_type", "external_system", "external_id"),
    ),
    ScopedUniqueConstraintSpec(
        "global_entity_map",
        "uq_gem_canonical_lookup",
        ("entity_type", "canonical_id", "external_system"),
    ),
    ScopedUniqueConstraintSpec("connections", "uq_connections_slug", ("slug",)),
    ScopedUniqueConstraintSpec(
        "connection_entities",
        "uq_connection_entities_source",
        ("connection_id", "source_entity_name"),
    ),
    ScopedUniqueConstraintSpec(
        "connection_oauth_tokens", "uq_connection_oauth_tokens_connection_id", ("connection_id",)
    ),
    ScopedUniqueConstraintSpec(
        "notification_templates",
        "uq_notification_templates_event_channel",
        ("event_type", "channel"),
    ),
    ScopedUniqueConstraintSpec(
        "notification_cooldown_buckets",
        "uq_notification_cooldown_buckets_key",
        ("route_id", "dedup_key", "bucket_epoch"),
    ),
    ScopedUniqueConstraintSpec(
        "notification_records", "uq_notification_records_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueConstraintSpec(
        "notification_inbox_states",
        "uq_notification_inbox_states_key",
        ("notification_id", "user_subject"),
    ),
    ScopedUniqueConstraintSpec(
        "notification_user_preferences",
        "uq_notification_user_prefs_key",
        ("user_subject", "event_type", "channel"),
    ),
    ScopedUniqueConstraintSpec(
        "webhook_endpoints", "uq_webhook_endpoints_slug", ("endpoint_slug",)
    ),
    ScopedUniqueConstraintSpec(
        "webhook_event_routes",
        "uq_webhook_routes_endpoint_pattern",
        ("endpoint_id", "event_pattern"),
    ),
    ScopedUniqueConstraintSpec("policies", "uq_policies_policy_key", ("policy_key",)),
)

PLATFORM_SCOPED_PARTIAL_INDEXES: tuple[ScopedPartialUniqueIndexSpec, ...] = (
    ScopedPartialUniqueIndexSpec(
        table="raw_event_audit",
        index_name="uq_raw_event_audit_dedup_key",
        columns=("source_system", "event_type", "external_dedup_key"),
        where_sql="external_dedup_key IS NOT NULL",
    ),
)

PLATFORM_COMPOSITE_FK_PARENTS: tuple[str, ...] = (
    "connections",
    "connection_entities",
    "notification_routes",
    "notification_records",
    "webhook_endpoints",
)

PLATFORM_COMPOSITE_FOREIGN_KEYS: tuple[CompositeForeignKeySpec, ...] = (
    CompositeForeignKeySpec(
        "connection_entities", "connection_id", "connections", on_delete_sql="CASCADE"
    ),
    CompositeForeignKeySpec(
        "sync_runs", "connection_entity_id", "connection_entities", on_delete_sql="CASCADE"
    ),
    CompositeForeignKeySpec(
        "connection_oauth_tokens", "connection_id", "connections", on_delete_sql="CASCADE"
    ),
    CompositeForeignKeySpec(
        "notification_cooldown_buckets", "route_id", "notification_routes", on_delete_sql="CASCADE"
    ),
    CompositeForeignKeySpec(
        "notification_deliveries",
        "notification_id",
        "notification_records",
        on_delete_sql="CASCADE",
    ),
    CompositeForeignKeySpec(
        "notification_deliveries",
        "route_id",
        "notification_routes",
        on_delete_sql="SET NULL (route_id)",
    ),
    CompositeForeignKeySpec(
        "notification_inbox_states",
        "notification_id",
        "notification_records",
        on_delete_sql="CASCADE",
    ),
    CompositeForeignKeySpec(
        "webhook_endpoints",
        "bound_connection_id",
        "connections",
        on_delete_sql="SET NULL (bound_connection_id)",
    ),
    CompositeForeignKeySpec(
        "webhook_event_routes", "endpoint_id", "webhook_endpoints", on_delete_sql="CASCADE"
    ),
)
