"""Low-level PostgreSQL 16 catalog-guarded DDL primitives for Multi-Tenant RLS overlays."""

from __future__ import annotations

import re
from collections.abc import Callable

import sqlalchemy as sa
from alembic import op
from sqlalchemy.engine import Connection

_SAFE_SQL_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

type SqlExecutor = Callable[[str], None]


def safe_ident(raw: str) -> str:
    clean = raw.strip()
    if _SAFE_SQL_IDENT_RE.fullmatch(clean) is None:
        raise ValueError(f"Invalid SQL identifier rejected by tenant_overlay: '{raw}'.")
    return clean


def bind_executor(connection: Connection | None) -> SqlExecutor:
    target = connection if connection is not None else op.get_bind()

    def _exec(sql: str) -> None:
        target.execute(sa.text(sql))

    return _exec


def enable_tenant_rls_on_table(
    table_name: str,
    *,
    connection: Connection | None = None,
) -> None:
    """Idempotently add ``tenant_id`` with fail-closed default and FORCE PG Row-Level Security."""
    tbl = safe_ident(table_name)
    exec_fn = bind_executor(connection)
    exec_fn(
        f"""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = '{tbl}'
                  AND column_name = 'tenant_id'
            ) THEN
                ALTER TABLE {tbl}
                ADD COLUMN tenant_id VARCHAR(64) NOT NULL
                DEFAULT NULLIF(current_setting('app.tenant_id', true), '');
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conrelid = '{tbl}'::regclass AND conname = 'ck_{tbl}_tenant_non_empty'
            ) THEN
                ALTER TABLE {tbl} ADD CONSTRAINT ck_{tbl}_tenant_non_empty CHECK (tenant_id <> '');
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = current_schema()
                  AND tablename = '{tbl}'
                  AND indexname = 'ix_{tbl}_tenant_id'
            ) THEN
                CREATE INDEX ix_{tbl}_tenant_id ON {tbl} (tenant_id);
            END IF;
            ALTER TABLE {tbl} ENABLE ROW LEVEL SECURITY;
            ALTER TABLE {tbl} FORCE ROW LEVEL SECURITY;
            IF NOT EXISTS (
                SELECT 1 FROM pg_policies
                WHERE schemaname = current_schema()
                  AND tablename = '{tbl}'
                  AND policyname = 'p_{tbl}_tenant_isolation'
            ) THEN
                CREATE POLICY p_{tbl}_tenant_isolation ON {tbl}
                USING (
                    NULLIF(current_setting('app.tenant_id', true), '') IS NOT NULL
                    AND tenant_id = current_setting('app.tenant_id', true)
                )
                WITH CHECK (
                    NULLIF(current_setting('app.tenant_id', true), '') IS NOT NULL
                    AND tenant_id = current_setting('app.tenant_id', true)
                );
            END IF;
        END $$;
        """
    )


def disable_tenant_rls_on_table(
    table_name: str,
    *,
    connection: Connection | None = None,
) -> None:
    """Revert tenant RLS column, policy, index, and check constraint on ``table_name``."""
    tbl = safe_ident(table_name)
    exec_fn = bind_executor(connection)
    exec_fn(f"DROP POLICY IF EXISTS p_{tbl}_tenant_isolation ON {tbl};")
    exec_fn(f"ALTER TABLE {tbl} NO FORCE ROW LEVEL SECURITY;")
    exec_fn(f"ALTER TABLE {tbl} DISABLE ROW LEVEL SECURITY;")
    exec_fn(f"DROP INDEX IF EXISTS ix_{tbl}_tenant_id;")
    exec_fn(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS ck_{tbl}_tenant_non_empty;")
    exec_fn(f"ALTER TABLE {tbl} DROP COLUMN IF EXISTS tenant_id;")


def scope_unique_constraint(
    table: str,
    constraint_name: str,
    columns: tuple[str, ...],
    *,
    connection: Connection | None = None,
) -> None:
    tbl = safe_ident(table)
    cname = safe_ident(constraint_name)
    cols = ", ".join(safe_ident(c) for c in ("tenant_id", *columns))
    exec_fn = bind_executor(connection)
    exec_fn(
        f"""
        DO $$
        DECLARE
            first_col text;
        BEGIN
            SELECT a.attname INTO first_col
            FROM pg_constraint c
            JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
            WHERE c.conrelid = '{tbl}'::regclass AND c.conname = '{cname}';
            IF first_col IS DISTINCT FROM 'tenant_id' THEN
                ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS {cname};
                ALTER TABLE {tbl} ADD CONSTRAINT {cname} UNIQUE ({cols});
            END IF;
        END $$;
        """
    )


def unscope_unique_constraint(
    table: str,
    constraint_name: str,
    columns: tuple[str, ...],
    *,
    connection: Connection | None = None,
) -> None:
    tbl = safe_ident(table)
    cname = safe_ident(constraint_name)
    cols = ", ".join(safe_ident(c) for c in columns)
    exec_fn = bind_executor(connection)
    exec_fn(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS {cname};")
    exec_fn(f"ALTER TABLE {tbl} ADD CONSTRAINT {cname} UNIQUE ({cols});")


def scope_partial_index(
    table: str,
    index_name: str,
    columns: tuple[str, ...],
    where_sql: str,
    *,
    connection: Connection | None = None,
) -> None:
    tbl = safe_ident(table)
    idx = safe_ident(index_name)
    cols = ", ".join(safe_ident(c) for c in ("tenant_id", *columns))
    exec_fn = bind_executor(connection)
    exec_fn(
        f"""
        DO $$
        DECLARE
            idx_def text;
        BEGIN
            SELECT indexdef INTO idx_def
            FROM pg_indexes
            WHERE schemaname = current_schema() AND tablename = '{tbl}' AND indexname = '{idx}';
            IF idx_def IS NULL OR position('(tenant_id,' IN idx_def) = 0 THEN
                DROP INDEX IF EXISTS {idx};
                CREATE UNIQUE INDEX {idx} ON {tbl} ({cols}) WHERE {where_sql};
            END IF;
        END $$;
        """
    )


def unscope_partial_index(
    table: str,
    index_name: str,
    columns: tuple[str, ...],
    where_sql: str,
    *,
    connection: Connection | None = None,
) -> None:
    tbl = safe_ident(table)
    idx = safe_ident(index_name)
    cols = ", ".join(safe_ident(c) for c in columns)
    exec_fn = bind_executor(connection)
    exec_fn(f"DROP INDEX IF EXISTS {idx};")
    exec_fn(f"CREATE UNIQUE INDEX {idx} ON {tbl} ({cols}) WHERE {where_sql};")


def ensure_composite_parent_unique(
    table: str,
    *,
    connection: Connection | None = None,
) -> None:
    tbl = safe_ident(table)
    exec_fn = bind_executor(connection)
    exec_fn(
        f"""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conrelid = '{tbl}'::regclass AND conname = 'uq_{tbl}_tenant_id_id'
            ) THEN
                ALTER TABLE {tbl} ADD CONSTRAINT uq_{tbl}_tenant_id_id UNIQUE (tenant_id, id);
            END IF;
        END $$;
        """
    )


def apply_composite_foreign_key(
    *,
    table: str,
    fk_column: str,
    parent_table: str,
    parent_column: str,
    composite_name: str,
    on_delete_sql: str,
    connection: Connection | None = None,
) -> None:
    tbl = safe_ident(table)
    col = safe_ident(fk_column)
    parent = safe_ident(parent_table)
    parent_col = safe_ident(parent_column)
    cname = safe_ident(composite_name)
    exec_fn = bind_executor(connection)
    exec_fn(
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
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conrelid = '{tbl}'::regclass AND conname = '{cname}'
            ) THEN
                ALTER TABLE {tbl} ADD CONSTRAINT {cname}
                FOREIGN KEY (tenant_id, {col})
                REFERENCES {parent} (tenant_id, {parent_col})
                ON DELETE {on_delete_sql};
            END IF;
        END $$;
        """
    )


__all__ = [
    "apply_composite_foreign_key",
    "bind_executor",
    "disable_tenant_rls_on_table",
    "enable_tenant_rls_on_table",
    "ensure_composite_parent_unique",
    "safe_ident",
    "scope_partial_index",
    "scope_unique_constraint",
    "unscope_partial_index",
    "unscope_unique_constraint",
]
