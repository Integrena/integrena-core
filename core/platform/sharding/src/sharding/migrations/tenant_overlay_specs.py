"""Declarative table, unique constraint, and composite FK specs for PG16 multi-tenant RLS."""

from __future__ import annotations

from runtime import (
    CompositeFkOverlaySpec,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)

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

PLATFORM_SCOPED_UNIQUE_CONSTRAINTS: tuple[ScopedUniqueOverlaySpec, ...] = (
    ScopedUniqueOverlaySpec(
        "delivery_ledger", "uq_delivery_ledger_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueOverlaySpec(
        "replay_ledger", "uq_replay_ledger_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueOverlaySpec(
        "global_entity_map",
        "uq_gem_external_lookup",
        ("entity_type", "external_system", "external_id"),
    ),
    ScopedUniqueOverlaySpec(
        "global_entity_map",
        "uq_gem_canonical_lookup",
        ("entity_type", "canonical_id", "external_system"),
    ),
    ScopedUniqueOverlaySpec("connections", "uq_connections_slug", ("slug",)),
    ScopedUniqueOverlaySpec(
        "connection_entities",
        "uq_connection_entities_source",
        ("connection_id", "source_entity_name"),
    ),
    ScopedUniqueOverlaySpec(
        "connection_oauth_tokens", "uq_connection_oauth_tokens_connection_id", ("connection_id",)
    ),
    ScopedUniqueOverlaySpec(
        "notification_templates",
        "uq_notification_templates_event_channel",
        ("event_type", "channel"),
    ),
    ScopedUniqueOverlaySpec(
        "notification_cooldown_buckets",
        "uq_notification_cooldown_buckets_key",
        ("route_id", "dedup_key", "bucket_epoch"),
    ),
    ScopedUniqueOverlaySpec(
        "notification_records", "uq_notification_records_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueOverlaySpec(
        "notification_inbox_states",
        "uq_notification_inbox_states_key",
        ("notification_id", "user_subject"),
    ),
    ScopedUniqueOverlaySpec(
        "notification_user_preferences",
        "uq_notification_user_prefs_key",
        ("user_subject", "event_type", "channel"),
    ),
    ScopedUniqueOverlaySpec("webhook_endpoints", "uq_webhook_endpoints_slug", ("endpoint_slug",)),
    ScopedUniqueOverlaySpec(
        "webhook_event_routes",
        "uq_webhook_routes_endpoint_pattern",
        ("endpoint_id", "event_pattern"),
    ),
    ScopedUniqueOverlaySpec("policies", "uq_policies_policy_key", ("policy_key",)),
)

PLATFORM_SCOPED_PARTIAL_INDEXES: tuple[ScopedPartialIndexOverlaySpec, ...] = (
    ScopedPartialIndexOverlaySpec(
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


def _fk(
    table: str,
    fk_column: str,
    parent_table: str,
    *,
    parent_column: str = "id",
    on_delete_sql: str = "CASCADE",
) -> CompositeFkOverlaySpec:
    return CompositeFkOverlaySpec(
        table=table,
        fk_column=fk_column,
        parent_table=parent_table,
        parent_column=parent_column,
        composite_name=f"fk_{table}_tenant_{fk_column}",
        on_delete_sql=on_delete_sql,
    )


PLATFORM_COMPOSITE_FOREIGN_KEYS: tuple[CompositeFkOverlaySpec, ...] = (
    _fk("connection_entities", "connection_id", "connections"),
    _fk("sync_runs", "connection_entity_id", "connection_entities"),
    _fk("connection_oauth_tokens", "connection_id", "connections"),
    _fk("notification_cooldown_buckets", "route_id", "notification_routes"),
    _fk("notification_deliveries", "notification_id", "notification_records"),
    _fk(
        "notification_deliveries",
        "route_id",
        "notification_routes",
        on_delete_sql="SET NULL (route_id)",
    ),
    _fk("notification_inbox_states", "notification_id", "notification_records"),
    _fk(
        "webhook_endpoints",
        "bound_connection_id",
        "connections",
        on_delete_sql="SET NULL (bound_connection_id)",
    ),
    _fk("webhook_event_routes", "endpoint_id", "webhook_endpoints"),
)


def build_platform_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble ``TenantTableOverlaySpec`` sequence representing the 20 platform tenant tables."""
    parent_set = frozenset(PLATFORM_COMPOSITE_FK_PARENTS)
    return tuple(
        TenantTableOverlaySpec(
            table_name=tbl,
            unique_constraints=tuple(
                u for u in PLATFORM_SCOPED_UNIQUE_CONSTRAINTS if u.table == tbl
            ),
            partial_unique_indexes=tuple(
                p for p in PLATFORM_SCOPED_PARTIAL_INDEXES if p.table == tbl
            ),
            composite_foreign_keys=tuple(
                f for f in PLATFORM_COMPOSITE_FOREIGN_KEYS if f.table == tbl
            ),
            has_id_pk=(tbl in parent_set),
        )
        for tbl in PLATFORM_TENANT_TABLES
    )


PLATFORM_OVERLAY_SPECS: tuple[TenantTableOverlaySpec, ...] = build_platform_overlay_specs()

__all__ = [
    "PLATFORM_COMPOSITE_FK_PARENTS",
    "PLATFORM_COMPOSITE_FOREIGN_KEYS",
    "PLATFORM_OVERLAY_SPECS",
    "PLATFORM_SCOPED_PARTIAL_INDEXES",
    "PLATFORM_SCOPED_UNIQUE_CONSTRAINTS",
    "PLATFORM_TENANT_TABLES",
    "build_platform_overlay_specs",
]
