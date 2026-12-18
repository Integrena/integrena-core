"""Pure-stdlib declarative multi-tenant overlay & control-plane migration manifests."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

_SQL_IDENT_RE = re.compile(r"\A[a-z_][a-z0-9_]{0,62}\Z")
_NAME_RE = re.compile(r"\A[a-z][a-z0-9_-]{0,63}\Z")
_ON_DELETE_SQL_RE = re.compile(
    r"\A(?:CASCADE|RESTRICT|NO ACTION|SET DEFAULT|SET NULL(?:\s*\(\s*([a-z_][a-z0-9_]{0,62})\s*\))?)\Z",
    re.IGNORECASE,
)
_WHERE_FORBIDDEN_RE = re.compile(r"(;|--|/\*|\*/)")


def _clean_ident(raw: str, *, field_name: str) -> str:
    clean = raw.strip()
    if _SQL_IDENT_RE.fullmatch(clean) is None:
        raise ValueError(f"Invalid SQL identifier for {field_name}: '{raw}'.")
    return clean


@dataclass(frozen=True)
class ScopedUniqueOverlaySpec:
    """Declarative natural-key UniqueConstraint recreated with ``tenant_id`` leading."""

    table: str
    constraint_name: str
    columns: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "table", _clean_ident(self.table, field_name="table"))
        object.__setattr__(
            self,
            "constraint_name",
            _clean_ident(self.constraint_name, field_name="constraint_name"),
        )
        if not self.columns:
            raise ValueError("ScopedUniqueOverlaySpec.columns must be non-empty.")
        object.__setattr__(
            self,
            "columns",
            tuple(_clean_ident(c, field_name="columns") for c in self.columns),
        )


@dataclass(frozen=True)
class ScopedPartialIndexOverlaySpec:
    """Declarative partial unique index recreated with ``tenant_id`` leading."""

    table: str
    index_name: str
    columns: tuple[str, ...]
    where_sql: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "table", _clean_ident(self.table, field_name="table"))
        object.__setattr__(
            self, "index_name", _clean_ident(self.index_name, field_name="index_name")
        )
        if not self.columns:
            raise ValueError("ScopedPartialIndexOverlaySpec.columns must be non-empty.")
        object.__setattr__(
            self,
            "columns",
            tuple(_clean_ident(c, field_name="columns") for c in self.columns),
        )
        clean_where = self.where_sql.strip()
        if not clean_where or _WHERE_FORBIDDEN_RE.search(clean_where) is not None:
            raise ValueError(
                f"ScopedPartialIndexOverlaySpec.where_sql invalid or unsafe: '{self.where_sql}'."
            )
        object.__setattr__(self, "where_sql", clean_where)


@dataclass(frozen=True)
class CompositeFkOverlaySpec:
    """Declarative composite ``(tenant_id, fk_col) -> parent(tenant_id, target_col)`` spec."""

    table: str
    fk_column: str
    parent_table: str
    parent_column: str
    composite_name: str
    on_delete_sql: str = "CASCADE"

    def __post_init__(self) -> None:
        object.__setattr__(self, "table", _clean_ident(self.table, field_name="table"))
        object.__setattr__(self, "fk_column", _clean_ident(self.fk_column, field_name="fk_column"))
        object.__setattr__(
            self, "parent_table", _clean_ident(self.parent_table, field_name="parent_table")
        )
        object.__setattr__(
            self,
            "parent_column",
            _clean_ident(self.parent_column, field_name="parent_column"),
        )
        object.__setattr__(
            self,
            "composite_name",
            _clean_ident(self.composite_name, field_name="composite_name"),
        )
        raw_on_delete = " ".join(self.on_delete_sql.strip().split())
        match = _ON_DELETE_SQL_RE.fullmatch(raw_on_delete)
        if match is None:
            raise ValueError(
                f"Invalid CompositeFkOverlaySpec.on_delete_sql: '{self.on_delete_sql}'."
            )
        col_group = match.group(1)
        clean_on_delete = (
            f"SET NULL ({col_group.lower()})" if col_group is not None else raw_on_delete.upper()
        )
        object.__setattr__(self, "on_delete_sql", clean_on_delete)


@dataclass(frozen=True)
class TenantTableOverlaySpec:
    """Declarative multi-tenant PG RLS overlay specification for one app module table."""

    table_name: str
    unique_constraints: tuple[ScopedUniqueOverlaySpec, ...] = ()
    partial_unique_indexes: tuple[ScopedPartialIndexOverlaySpec, ...] = ()
    composite_foreign_keys: tuple[CompositeFkOverlaySpec, ...] = ()
    has_id_pk: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "table_name", _clean_ident(self.table_name, field_name="table_name")
        )


@dataclass(frozen=True)
class ControlMigrationsManifest:
    """Declarative entry-point manifest registered via ``integrena.control_migrations``."""

    name: str
    migrations_dir: Path

    def __post_init__(self) -> None:
        clean_name = self.name.strip().lower()
        if not clean_name or _NAME_RE.fullmatch(clean_name) is None:
            raise ValueError(
                f"Invalid ControlMigrationsManifest.name '{self.name}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        object.__setattr__(self, "name", clean_name)


__all__ = [
    "CompositeFkOverlaySpec",
    "ControlMigrationsManifest",
    "ScopedPartialIndexOverlaySpec",
    "ScopedUniqueOverlaySpec",
    "TenantTableOverlaySpec",
]
