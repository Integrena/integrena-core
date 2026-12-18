"""Declarative PostgreSQL 16 Multi-Tenant RLS, Named UQ & Composite-FK Overlay Engine."""

from __future__ import annotations

import re

import sqlalchemy as sa
from alembic import op

from sharding.migrations.tenant_overlay_specs import (
    PLATFORM_COMPOSITE_FK_PARENTS,
    PLATFORM_COMPOSITE_FOREIGN_KEYS,
    PLATFORM_SCOPED_PARTIAL_INDEXES,
    PLATFORM_SCOPED_UNIQUE_CONSTRAINTS,
    PLATFORM_TENANT_TABLES,
    ScopedPartialUniqueIndexSpec,
    ScopedUniqueConstraintSpec,
)

_SAFE_SQL_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


def _safe_ident(raw: str) -> str:
    clean = raw.strip()
    if _SAFE_SQL_IDENT_RE.fullmatch(clean) is None:
        raise ValueError(f"Invalid SQL identifier rejected by tenant_overlay: '{raw}'.")
    return clean


def enable_tenant_rls_on_table(table_name: str) -> None:
    """Add ``tenant_id`` with fail-closed default and ENABLE/FORCE PG Row-Level Security."""
    tbl = _safe_ident(table_name)
    op.execute(
        sa.text(
            f"ALTER TABLE {tbl} "
            "ADD COLUMN tenant_id VARCHAR(64) NOT NULL "
            "DEFAULT NULLIF(current_setting('app.tenant_id', true), '');"
        )
    )
    op.execute(
        sa.text(
            f"ALTER TABLE {tbl} ADD CONSTRAINT ck_{tbl}_tenant_non_empty CHECK (tenant_id <> '');"
        )
    )
    op.execute(sa.text(f"CREATE INDEX ix_{tbl}_tenant_id ON {tbl} (tenant_id);"))
    op.execute(sa.text(f"ALTER TABLE {tbl} ENABLE ROW LEVEL SECURITY;"))
    op.execute(sa.text(f"ALTER TABLE {tbl} FORCE ROW LEVEL SECURITY;"))
    op.execute(
        sa.text(
            f"CREATE POLICY p_{tbl}_tenant_isolation ON {tbl} "
            "USING ("
            "NULLIF(current_setting('app.tenant_id', true), '') IS NOT NULL "
            "AND tenant_id = current_setting('app.tenant_id', true)"
            ") "
            "WITH CHECK ("
            "NULLIF(current_setting('app.tenant_id', true), '') IS NOT NULL "
            "AND tenant_id = current_setting('app.tenant_id', true)"
            ");"
        )
    )


def disable_tenant_rls_on_table(table_name: str) -> None:
    """Revert tenant RLS column, policy, index, and check constraint on ``table_name``."""
    tbl = _safe_ident(table_name)
    op.execute(sa.text(f"DROP POLICY IF EXISTS p_{tbl}_tenant_isolation ON {tbl};"))
    op.execute(sa.text(f"ALTER TABLE {tbl} NO FORCE ROW LEVEL SECURITY;"))
    op.execute(sa.text(f"ALTER TABLE {tbl} DISABLE ROW LEVEL SECURITY;"))
    op.execute(sa.text(f"DROP INDEX IF EXISTS ix_{tbl}_tenant_id;"))
    op.execute(sa.text(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS ck_{tbl}_tenant_non_empty;"))
    op.execute(sa.text(f"ALTER TABLE {tbl} DROP COLUMN IF EXISTS tenant_id;"))


def _scope_unique_constraint(spec: ScopedUniqueConstraintSpec) -> None:
    tbl = _safe_ident(spec.table)
    cname = _safe_ident(spec.constraint_name)
    cols = ", ".join(_safe_ident(c) for c in ("tenant_id", *spec.columns))
    op.execute(sa.text(f"ALTER TABLE {tbl} DROP CONSTRAINT {cname};"))
    op.execute(sa.text(f"ALTER TABLE {tbl} ADD CONSTRAINT {cname} UNIQUE ({cols});"))


def _unscope_unique_constraint(spec: ScopedUniqueConstraintSpec) -> None:
    tbl = _safe_ident(spec.table)
    cname = _safe_ident(spec.constraint_name)
    cols = ", ".join(_safe_ident(c) for c in spec.columns)
    op.execute(sa.text(f"ALTER TABLE {tbl} DROP CONSTRAINT {cname};"))
    op.execute(sa.text(f"ALTER TABLE {tbl} ADD CONSTRAINT {cname} UNIQUE ({cols});"))


def _scope_partial_index(spec: ScopedPartialUniqueIndexSpec) -> None:
    tbl = _safe_ident(spec.table)
    idx = _safe_ident(spec.index_name)
    cols = ", ".join(_safe_ident(c) for c in ("tenant_id", *spec.columns))
    op.execute(sa.text(f"DROP INDEX {idx};"))
    op.execute(sa.text(f"CREATE UNIQUE INDEX {idx} ON {tbl} ({cols}) WHERE {spec.where_sql};"))


def _unscope_partial_index(spec: ScopedPartialUniqueIndexSpec) -> None:
    tbl = _safe_ident(spec.table)
    idx = _safe_ident(spec.index_name)
    cols = ", ".join(_safe_ident(c) for c in spec.columns)
    op.execute(sa.text(f"DROP INDEX {idx};"))
    op.execute(sa.text(f"CREATE UNIQUE INDEX {idx} ON {tbl} ({cols}) WHERE {spec.where_sql};"))


def _drop_single_column_fk(table: str, fk_column: str) -> None:
    tbl = _safe_ident(table)
    col = _safe_ident(fk_column)
    op.execute(
        sa.text(
            f"""
            DO $$
            DECLARE
                fk_name text;
            BEGIN
                SELECT c.conname INTO fk_name
                FROM pg_constraint c
                JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
                WHERE c.conrelid = '{tbl}'::regclass
                  AND c.contype = 'f'
                  AND array_length(c.conkey, 1) = 1
                  AND a.attname = '{col}';
                IF fk_name IS NOT NULL THEN
                    EXECUTE format('ALTER TABLE {tbl} DROP CONSTRAINT %I', fk_name);
                END IF;
            END $$;
            """
        )
    )


def apply_platform_multi_tenant_overlay() -> None:
    """Apply fail-closed PG RLS, composite uniques, and composite FKs across all 20 tables."""
    for table_name in PLATFORM_TENANT_TABLES:
        enable_tenant_rls_on_table(table_name)

    for uq in PLATFORM_SCOPED_UNIQUE_CONSTRAINTS:
        _scope_unique_constraint(uq)

    for pidx in PLATFORM_SCOPED_PARTIAL_INDEXES:
        _scope_partial_index(pidx)

    for parent in PLATFORM_COMPOSITE_FK_PARENTS:
        tbl = _safe_ident(parent)
        op.execute(
            sa.text(
                f"ALTER TABLE {tbl} ADD CONSTRAINT uq_{tbl}_tenant_id_id UNIQUE (tenant_id, id);"
            )
        )

    for fk in PLATFORM_COMPOSITE_FOREIGN_KEYS:
        _drop_single_column_fk(fk.table, fk.fk_column)
        tbl = _safe_ident(fk.table)
        col = _safe_ident(fk.fk_column)
        parent = _safe_ident(fk.parent_table)
        parent_col = _safe_ident(fk.parent_column)
        cname = _safe_ident(fk.composite_name)
        op.execute(
            sa.text(
                f"ALTER TABLE {tbl} ADD CONSTRAINT {cname} "
                f"FOREIGN KEY (tenant_id, {col}) "
                f"REFERENCES {parent} (tenant_id, {parent_col}) "
                f"ON DELETE {fk.on_delete_sql};"
            )
        )


def revert_platform_multi_tenant_overlay() -> None:
    """Revert Multi-Tenant RLS overlay back to Dedicated single-tenant platform schema."""
    for fk in reversed(PLATFORM_COMPOSITE_FOREIGN_KEYS):
        tbl = _safe_ident(fk.table)
        col = _safe_ident(fk.fk_column)
        parent = _safe_ident(fk.parent_table)
        parent_col = _safe_ident(fk.parent_column)
        cname = _safe_ident(fk.composite_name)
        single_action = "SET NULL" if fk.on_delete_sql.startswith("SET NULL") else fk.on_delete_sql
        op.execute(sa.text(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS {cname};"))
        op.execute(
            sa.text(
                f"ALTER TABLE {tbl} ADD CONSTRAINT {tbl}_{col}_fkey "
                f"FOREIGN KEY ({col}) REFERENCES {parent} ({parent_col}) ON DELETE {single_action};"
            )
        )

    for parent in reversed(PLATFORM_COMPOSITE_FK_PARENTS):
        tbl = _safe_ident(parent)
        op.execute(sa.text(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS uq_{tbl}_tenant_id_id;"))

    for pidx in reversed(PLATFORM_SCOPED_PARTIAL_INDEXES):
        _unscope_partial_index(pidx)

    for uq in reversed(PLATFORM_SCOPED_UNIQUE_CONSTRAINTS):
        _unscope_unique_constraint(uq)

    for table_name in reversed(PLATFORM_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name)
