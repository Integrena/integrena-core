"""Declarative, idempotent PG16 Multi-Tenant RLS, Named UQ & Composite-FK Overlay Engine."""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op
from sqlalchemy.engine import Connection

from runtime import (
    CompositeFkOverlaySpec,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)
from sharding.migrations._ddl_primitives import (
    apply_composite_foreign_key,
    bind_executor,
    disable_tenant_rls_on_table,
    enable_tenant_rls_on_table,
    ensure_composite_parent_unique,
    safe_ident,
    scope_partial_index,
    scope_unique_constraint,
    unscope_partial_index,
    unscope_unique_constraint,
)
from sharding.migrations.tenant_overlay_specs import (
    PLATFORM_COMPOSITE_FK_PARENTS,
    PLATFORM_COMPOSITE_FOREIGN_KEYS,
    PLATFORM_OVERLAY_SPECS,
    PLATFORM_SCOPED_PARTIAL_INDEXES,
    PLATFORM_SCOPED_UNIQUE_CONSTRAINTS,
    PLATFORM_TENANT_TABLES,
)


def apply_module_tenant_overlays(
    connection: Connection,
    specs: Sequence[TenantTableOverlaySpec],
) -> None:
    """Apply idempotent PG16 RLS, scoped UQs/indexes & composite FKs for module/platform specs."""
    for spec in specs:
        enable_tenant_rls_on_table(spec.table_name, connection=connection)
        for uq in spec.unique_constraints:
            scope_unique_constraint(uq.table, uq.constraint_name, uq.columns, connection=connection)
        for pidx in spec.partial_unique_indexes:
            scope_partial_index(
                pidx.table, pidx.index_name, pidx.columns, pidx.where_sql, connection=connection
            )
        if spec.has_id_pk:
            ensure_composite_parent_unique(spec.table_name, connection=connection)
        for fk in spec.composite_foreign_keys:
            apply_composite_foreign_key(
                table=fk.table,
                fk_column=fk.fk_column,
                parent_table=fk.parent_table,
                parent_column=fk.parent_column,
                composite_name=fk.composite_name,
                on_delete_sql=fk.on_delete_sql,
                connection=connection,
            )


def apply_platform_multi_tenant_overlay() -> None:
    """Apply fail-closed PG RLS, composite uniques, and composite FKs across all 20 tables."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_OVERLAY_SPECS)


def revert_platform_multi_tenant_overlay() -> None:
    """Revert Multi-Tenant RLS overlay back to Dedicated single-tenant platform schema."""
    conn = op.get_bind()
    exec_fn = bind_executor(conn)
    for fk in reversed(PLATFORM_COMPOSITE_FOREIGN_KEYS):
        tbl = safe_ident(fk.table)
        col = safe_ident(fk.fk_column)
        parent = safe_ident(fk.parent_table)
        parent_col = safe_ident(fk.parent_column)
        cname = safe_ident(fk.composite_name)
        single_action = "SET NULL" if fk.on_delete_sql.startswith("SET NULL") else fk.on_delete_sql
        exec_fn(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS {cname};")
        exec_fn(
            f"ALTER TABLE {tbl} ADD CONSTRAINT {tbl}_{col}_fkey "
            f"FOREIGN KEY ({col}) REFERENCES {parent} ({parent_col}) ON DELETE {single_action};"
        )
    for parent in reversed(PLATFORM_COMPOSITE_FK_PARENTS):
        tbl = safe_ident(parent)
        exec_fn(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS uq_{tbl}_tenant_id_id;")
    for pidx in reversed(PLATFORM_SCOPED_PARTIAL_INDEXES):
        unscope_partial_index(
            pidx.table, pidx.index_name, pidx.columns, pidx.where_sql, connection=conn
        )
    for uq in reversed(PLATFORM_SCOPED_UNIQUE_CONSTRAINTS):
        unscope_unique_constraint(uq.table, uq.constraint_name, uq.columns, connection=conn)
    for table_name in reversed(PLATFORM_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


__all__ = [
    "CompositeFkOverlaySpec",
    "ScopedPartialIndexOverlaySpec",
    "ScopedUniqueOverlaySpec",
    "TenantTableOverlaySpec",
    "apply_module_tenant_overlays",
    "apply_platform_multi_tenant_overlay",
    "disable_tenant_rls_on_table",
    "enable_tenant_rls_on_table",
    "revert_platform_multi_tenant_overlay",
]
