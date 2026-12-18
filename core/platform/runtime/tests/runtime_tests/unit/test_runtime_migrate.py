"""Unit tests for runtime.migrate multi-branch Alembic configuration builder."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import pytest
from alembic.script import ScriptDirectory

from runtime import (
    CONTROL_MIGRATIONS_ENTRY_POINT_GROUP,
    MODULE_ENTRY_POINT_GROUP,
    TENANCY_ENTRY_POINT_GROUP,
    CallableRef,
    ControlMigrationsManifest,
    ModuleManifest,
    TenancyManifest,
    TenantTableOverlaySpec,
    load_control_migration_manifests,
)
from runtime.migrate import MultiTenantMigrationScope, build_alembic_config, load_module_tables

_REPO_ROOT = Path(__file__).resolve().parents[6]

_TABLES_LOADED: list[str] = []
_NON_CALLABLE_LOADER = 42


def _record_tables_loaded() -> None:
    _TABLES_LOADED.append("loaded")


@dataclass(frozen=True)
class _FakeEntryPoint:
    name: str
    value: str
    target: object

    def load(self) -> object:
        return self.target


@pytest.mark.unit
def test_build_alembic_config_sets_multi_branch_version_locations(tmp_path: Path) -> None:
    migrations_root = tmp_path / "migrations"
    platform_dir = migrations_root / "versions"
    platform_dir.mkdir(parents=True)
    alembic_ini = migrations_root / "alembic.ini"
    alembic_ini.write_text(
        f"[alembic]\nscript_location = {migrations_root}\n",
        encoding="utf-8",
    )
    mod_a_dir = tmp_path / "mod_a_versions"
    mod_a_dir.mkdir()
    mod_b_dir = tmp_path / "mod_b_versions"
    mod_b_dir.mkdir()

    manifests = (
        ModuleManifest(name="mod_a", migrations_dir=mod_a_dir),
        ModuleManifest(name="mod_no_mig"),
        ModuleManifest(name="mod_b", migrations_dir=mod_b_dir),
    )
    cfg, resolved = build_alembic_config(alembic_ini=alembic_ini, manifests=manifests)
    assert resolved == manifests
    version_locations = cfg.get_main_option("version_locations") or ""
    assert cfg.get_main_option("path_separator") == "os"
    parts = version_locations.split(os.pathsep)
    assert parts == [
        str(platform_dir.resolve()),
        str(mod_a_dir.resolve()),
        str(mod_b_dir.resolve()),
    ]


@pytest.mark.unit
def test_build_alembic_config_fails_closed_when_module_dir_missing(tmp_path: Path) -> None:
    migrations_root = tmp_path / "migrations"
    (migrations_root / "versions").mkdir(parents=True)
    alembic_ini = migrations_root / "alembic.ini"
    alembic_ini.write_text(
        f"[alembic]\nscript_location = {migrations_root}\n",
        encoding="utf-8",
    )
    missing_dir = tmp_path / "does_not_exist"
    manifest = ModuleManifest(name="broken_mod", migrations_dir=missing_dir)

    with pytest.raises(FileNotFoundError, match="broken_mod"):
        build_alembic_config(alembic_ini=alembic_ini, manifests=(manifest,))


@pytest.mark.unit
def test_build_alembic_config_fails_closed_when_alembic_ini_missing(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Alembic config"):
        build_alembic_config(alembic_ini=tmp_path / "missing.ini", manifests=())


@pytest.mark.unit
def test_load_module_tables_validates_callable_ref() -> None:
    _TABLES_LOADED.clear()
    load_module_tables(
        (
            ModuleManifest(name="no_tables"),
            ModuleManifest(
                name="demo",
                tables_loader=CallableRef(__name__, "_record_tables_loaded"),
            ),
        )
    )
    assert _TABLES_LOADED == ["loaded"]

    with pytest.raises(RuntimeError, match="Failed to resolve tables_loader"):
        load_module_tables(
            (ModuleManifest(name="bad", tables_loader=CallableRef("no.such.mod", "fn")),)
        )

    with pytest.raises(RuntimeError, match="not callable"):
        load_module_tables(
            (
                ModuleManifest(
                    name="bad",
                    tables_loader=CallableRef(__name__, "_NON_CALLABLE_LOADER"),
                ),
            )
        )


@pytest.mark.unit
def test_build_alembic_config_loads_enabled_modules_via_entry_points(tmp_path: Path) -> None:
    migrations_root = tmp_path / "migrations"
    (migrations_root / "versions").mkdir(parents=True)
    alembic_ini = migrations_root / "alembic.ini"
    alembic_ini.write_text(
        f"[alembic]\nscript_location = {migrations_root}\n",
        encoding="utf-8",
    )
    mod_dir = tmp_path / "demo_versions"
    mod_dir.mkdir()
    manifest = ModuleManifest(name="demo", migrations_dir=mod_dir)
    eps = (_FakeEntryPoint(name="demo", value="demo:build", target=lambda: manifest),)

    cfg, resolved = build_alembic_config(
        alembic_ini=alembic_ini,
        enabled_modules=("demo",),
        entry_points_fn=lambda _grp: eps,
    )
    assert resolved == (manifest,)
    assert str(mod_dir.resolve()) in (cfg.get_main_option("version_locations") or "")


@pytest.mark.unit
def test_build_alembic_config_parses_real_multi_branch_script_directory() -> None:
    alembic_ini = _REPO_ROOT / "migrations" / "alembic.ini"
    cfg_platform, _ = build_alembic_config(alembic_ini=alembic_ini, enabled_modules=())
    assert ScriptDirectory.from_config(cfg_platform).get_heads() == ["platform_0001"]

    cfg_energy, _ = build_alembic_config(alembic_ini=alembic_ini, enabled_modules=("energy",))
    assert set(ScriptDirectory.from_config(cfg_energy).get_heads()) == {
        "platform_0001",
        "energy_0001",
    }


@pytest.mark.unit
def test_build_alembic_config_control_plane_scope_uses_control_plane_db_url() -> None:
    alembic_ini = _REPO_ROOT / "migrations" / "alembic.ini"
    cfg_cp, _ = build_alembic_config(
        alembic_ini=alembic_ini,
        enabled_modules=(),
        mt_scope=MultiTenantMigrationScope.CONTROL_PLANE,
        environ={
            "INTEGRENA_ENV": "local",
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/shard_data",
            "INTEGRENA_CONTROL_PLANE_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/cp_global",
        },
    )
    assert cfg_cp.get_main_option("sqlalchemy.url") == (
        "postgresql+asyncpg://u:p@localhost:5432/cp_global"
    )
    assert set(ScriptDirectory.from_config(cfg_cp).get_heads()) == {
        "sharding_cp_0001",
        "identity_cp_0001",
        "control_plane_cp_0001",
    }


@pytest.mark.unit
def test_control_migrations_discovery_merges_multiple_packages(tmp_path: Path) -> None:
    migrations_root = tmp_path / "migrations"
    (migrations_root / "versions").mkdir(parents=True)
    alembic_ini = migrations_root / "alembic.ini"
    alembic_ini.write_text(f"[alembic]\nscript_location = {migrations_root}\n", encoding="utf-8")

    cp_a = tmp_path / "cp_a"
    cp_b = tmp_path / "cp_b"
    cp_a.mkdir()
    cp_b.mkdir()

    def _eps(group: str) -> tuple[_FakeEntryPoint, ...]:
        if group == TENANCY_ENTRY_POINT_GROUP:
            return (
                _FakeEntryPoint(
                    name="default",
                    value="sharding:tenancy",
                    target=lambda: TenancyManifest(name="default"),
                ),
            )
        if group == CONTROL_MIGRATIONS_ENTRY_POINT_GROUP:
            return (
                _FakeEntryPoint(
                    name="alpha",
                    value="alpha:cp",
                    target=lambda: ControlMigrationsManifest(name="alpha", migrations_dir=cp_a),
                ),
                _FakeEntryPoint(
                    name="beta",
                    value="beta:cp",
                    target=lambda: ControlMigrationsManifest(name="beta", migrations_dir=cp_b),
                ),
            )
        return ()

    discovered = load_control_migration_manifests(entry_points_fn=_eps)
    assert [m.name for m in discovered] == ["alpha", "beta"]

    cfg_cp, _ = build_alembic_config(
        alembic_ini=alembic_ini,
        manifests=(),
        mt_scope=MultiTenantMigrationScope.CONTROL_PLANE,
        entry_points_fn=_eps,
        environ={
            "INTEGRENA_ENV": "local",
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
            "INTEGRENA_CONTROL_PLANE_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/cp",
        },
    )
    parts = (cfg_cp.get_main_option("version_locations") or "").split(os.pathsep)
    assert parts == [str(cp_a.resolve()), str(cp_b.resolve())]


@pytest.mark.unit
def test_build_alembic_config_control_plane_fails_closed_when_empty(tmp_path: Path) -> None:
    migrations_root = tmp_path / "migrations"
    (migrations_root / "versions").mkdir(parents=True)
    alembic_ini = migrations_root / "alembic.ini"
    alembic_ini.write_text(f"[alembic]\nscript_location = {migrations_root}\n", encoding="utf-8")

    def _eps(group: str) -> tuple[_FakeEntryPoint, ...]:
        if group == TENANCY_ENTRY_POINT_GROUP:
            return (
                _FakeEntryPoint(
                    name="default",
                    value="sharding:tenancy",
                    target=lambda: TenancyManifest(name="default"),
                ),
            )
        return ()

    with pytest.raises(RuntimeError, match="No control-plane migration locations"):
        build_alembic_config(
            alembic_ini=alembic_ini,
            manifests=(),
            mt_scope=MultiTenantMigrationScope.CONTROL_PLANE,
            entry_points_fn=_eps,
            environ={
                "INTEGRENA_ENV": "local",
                "INTEGRENA_TENANCY_MODE": "multi_tenant",
                "INTEGRENA_CONTROL_PLANE_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/cp",
            },
        )


@pytest.mark.unit
def test_build_alembic_config_injects_module_overlay_specs_in_multi_tenant(tmp_path: Path) -> None:
    migrations_root = tmp_path / "migrations"
    (migrations_root / "versions").mkdir(parents=True)
    alembic_ini = migrations_root / "alembic.ini"
    alembic_ini.write_text(f"[alembic]\nscript_location = {migrations_root}\n", encoding="utf-8")
    mod_dir = tmp_path / "mod_versions"
    mod_dir.mkdir()
    overlay_ref = CallableRef("sharding.migrations.tenant_overlay", "apply_module_tenant_overlays")
    spec = TenantTableOverlaySpec(table_name="sample_items")

    def _eps(group: str) -> tuple[_FakeEntryPoint, ...]:
        if group == MODULE_ENTRY_POINT_GROUP:
            return (
                _FakeEntryPoint(
                    name="sample",
                    value="sample:mod",
                    target=lambda: ModuleManifest(
                        name="sample",
                        migrations_dir=mod_dir,
                        tenant_overlay_specs=(spec,),
                    ),
                ),
            )
        if group == TENANCY_ENTRY_POINT_GROUP:
            return (
                _FakeEntryPoint(
                    name="default",
                    value="sharding:tenancy",
                    target=lambda: TenancyManifest(
                        name="default",
                        module_overlay_factory=overlay_ref,
                    ),
                ),
            )
        return ()

    cfg, _ = build_alembic_config(
        alembic_ini=alembic_ini,
        enabled_modules=("sample",),
        mt_scope=MultiTenantMigrationScope.DATA_PLANE,
        entry_points_fn=_eps,
        environ={
            "INTEGRENA_ENV": "local",
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
        },
    )
    assert cfg.attributes["module_tenant_overlay_specs"] == (spec,)
    assert cfg.attributes["module_tenant_overlay_factory"] == overlay_ref
