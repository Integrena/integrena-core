"""Dynamic multi-branch Alembic migration CLI (`python -m runtime.migrate upgrade heads`)."""

from __future__ import annotations

import argparse
import os
from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType

from alembic import command
from alembic.config import Config

from config import RuntimeSettings, TenancyMode
from runtime.loader import (
    EntryPointPort,
    load_control_migration_manifests,
    load_module_manifests,
    load_tenancy_manifest,
    resolve_callable_ref,
)
from runtime.manifest import ModuleManifest, TenantTableOverlaySpec

_DEFAULT_ALEMBIC_INI = Path("migrations/alembic.ini")


class MultiTenantMigrationScope(StrEnum):
    """Target migration scope when ``tenancy_mode`` is ``TenancyMode.MULTI_TENANT``."""

    ALL = "all"
    CONTROL_PLANE = "control-plane"
    DATA_PLANE = "data-plane"


def load_module_tables(manifests: Sequence[ModuleManifest]) -> None:
    """Invoke each enabled module's lazy ``tables_loader`` to register ORM models on ``Base.metadata``."""
    for manifest in manifests:
        if manifest.tables_loader is None:
            continue
        loader_res = resolve_callable_ref(manifest.tables_loader)
        if loader_res.is_err:
            err = loader_res.unwrap_err()
            raise RuntimeError(
                f"Failed to resolve tables_loader for module '{manifest.name}': {err.message}"
            )
        loader = loader_res.unwrap()
        if not callable(loader):
            raise TypeError(
                f"tables_loader for module '{manifest.name}' is not callable "
                f"(got {type(loader).__name__})."
            )
        loader()


def _append_unique_dir(
    locations: list[str],
    seen_locs: set[str],
    directory: Path,
    *,
    label: str,
) -> None:
    resolved = directory.resolve()
    if not resolved.is_dir():
        raise FileNotFoundError(f"{label} migrations_dir does not exist: '{resolved}'.")
    loc_str = str(resolved)
    if loc_str not in seen_locs:
        seen_locs.add(loc_str)
        locations.append(loc_str)


def build_alembic_config(
    *,
    alembic_ini: Path = _DEFAULT_ALEMBIC_INI,
    enabled_modules: Sequence[str] | None = None,
    manifests: Sequence[ModuleManifest] | None = None,
    environ: Mapping[str, str] | None = None,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
    mt_scope: MultiTenantMigrationScope = MultiTenantMigrationScope.ALL,
) -> tuple[Config, tuple[ModuleManifest, ...]]:
    """Compose an Alembic ``Config`` dynamically injecting enabled module and tenancy migrations."""
    if not alembic_ini.is_file():
        raise FileNotFoundError(f"Alembic config not found at '{alembic_ini}'.")

    env_map = os.environ if environ is None else environ
    settings: RuntimeSettings | None = None
    if manifests is not None:
        resolved_manifests = tuple(manifests)
    else:
        settings = RuntimeSettings.from_env(env_map)
        module_names = (
            tuple(enabled_modules) if enabled_modules is not None else settings.enabled_modules
        )
        resolved_manifests = load_module_manifests(module_names, entry_points_fn=entry_points_fn)

    tenancy_mode = (
        settings.tenancy_mode
        if settings is not None
        else RuntimeSettings.from_env(env_map).tenancy_mode
        if "INTEGRENA_TENANCY_MODE" in env_map
        else TenancyMode.DEDICATED
    )
    if (
        tenancy_mode is TenancyMode.MULTI_TENANT
        and mt_scope is MultiTenantMigrationScope.CONTROL_PLANE
    ):
        cp_settings = settings if settings is not None else RuntimeSettings.from_env(env_map)
        cp_url = cp_settings.control_plane_database_url or cp_settings.database_url
        if not cp_url or not cp_url.strip():
            raise ValueError(
                "INTEGRENA_CONTROL_PLANE_DATABASE_URL (or INTEGRENA_DATABASE_URL) is required "
                "for Multi-Tenant control-plane migrations."
            )
        cfg = Config(str(alembic_ini))
        tenancy_manifest = load_tenancy_manifest(entry_points_fn=entry_points_fn)
        locations: list[str] = []
        seen_locs: set[str] = set()
        if tenancy_manifest.control_migrations_dir is not None:
            _append_unique_dir(
                locations,
                seen_locs,
                tenancy_manifest.control_migrations_dir,
                label=f"Tenancy '{tenancy_manifest.name}' control",
            )
        for cp_manifest in load_control_migration_manifests(entry_points_fn=entry_points_fn):
            _append_unique_dir(
                locations,
                seen_locs,
                cp_manifest.migrations_dir,
                label=f"ControlMigrations '{cp_manifest.name}'",
            )
        if not locations:
            raise RuntimeError(
                "No control-plane migration locations were discovered for '--mt-scope control-plane'."
            )
        cfg.set_main_option("sqlalchemy.url", cp_url.replace("%", "%%"))
        cfg.set_main_option("path_separator", "os")
        cfg.set_main_option("version_locations", os.pathsep.join(locations))
        return cfg, resolved_manifests

    load_module_tables(resolved_manifests)

    cfg = Config(str(alembic_ini))
    base_script_loc = cfg.get_main_option("script_location") or str(alembic_ini.parent)
    base_versions_dir = (Path(base_script_loc) / "versions").resolve()
    locations = [str(base_versions_dir)]
    seen_locs = {str(base_versions_dir)}

    for manifest in resolved_manifests:
        if manifest.migrations_dir is None:
            continue
        _append_unique_dir(
            locations,
            seen_locs,
            manifest.migrations_dir,
            label=f"Module '{manifest.name}'",
        )

    if tenancy_mode is TenancyMode.MULTI_TENANT:
        tenancy_manifest = load_tenancy_manifest(entry_points_fn=entry_points_fn)
        if tenancy_manifest.tenant_rls_migrations_dir is not None:
            _append_unique_dir(
                locations,
                seen_locs,
                tenancy_manifest.tenant_rls_migrations_dir,
                label=f"Tenancy '{tenancy_manifest.name}' RLS",
            )
        if mt_scope is MultiTenantMigrationScope.ALL:
            if tenancy_manifest.control_migrations_dir is not None:
                _append_unique_dir(
                    locations,
                    seen_locs,
                    tenancy_manifest.control_migrations_dir,
                    label=f"Tenancy '{tenancy_manifest.name}' control",
                )
            for cp_manifest in load_control_migration_manifests(entry_points_fn=entry_points_fn):
                _append_unique_dir(
                    locations,
                    seen_locs,
                    cp_manifest.migrations_dir,
                    label=f"ControlMigrations '{cp_manifest.name}'",
                )
        overlay_specs: tuple[TenantTableOverlaySpec, ...] = tuple(
            spec for manifest in resolved_manifests for spec in manifest.tenant_overlay_specs
        )
        if overlay_specs and tenancy_manifest.module_overlay_factory is not None:
            cfg.attributes["module_tenant_overlay_specs"] = overlay_specs
            cfg.attributes["module_tenant_overlay_factory"] = (
                tenancy_manifest.module_overlay_factory
            )

    cfg.set_main_option("path_separator", "os")
    cfg.set_main_option("version_locations", os.pathsep.join(locations))
    return cfg, resolved_manifests


def _run_upgrade(cfg: Config, ns: argparse.Namespace) -> None:
    cfg.attributes["apply_module_tenant_overlays"] = True
    command.upgrade(cfg, str(ns.revision))


_MIGRATE_COMMANDS: Mapping[str, Callable[[Config, argparse.Namespace], None]] = MappingProxyType(
    {
        "upgrade": _run_upgrade,
        "downgrade": lambda cfg, ns: command.downgrade(cfg, str(ns.revision)),
        "heads": lambda cfg, _ns: command.heads(cfg, verbose=True),
        "current": lambda cfg, _ns: command.current(cfg, verbose=True),
    }
)


def main(argv: Sequence[str] | None = None) -> int:
    """Run Alembic migration commands across core platform + enabled solution/app branches."""
    parser = argparse.ArgumentParser(prog="python -m runtime.migrate")
    parser.add_argument(
        "-c",
        "--config",
        type=Path,
        default=_DEFAULT_ALEMBIC_INI,
        help="Path to Alembic configuration file (default: migrations/alembic.ini).",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    parser.add_argument(
        "--mt-scope",
        choices=[scope.value for scope in MultiTenantMigrationScope],
        default=MultiTenantMigrationScope.ALL.value,
        help="Target multi-tenant DB scope (all, control-plane, data-plane).",
    )
    up = sub.add_parser("upgrade", help="Upgrade database to target revision(s).")
    up.add_argument("revision", nargs="?", default="heads")
    down = sub.add_parser("downgrade", help="Downgrade database to target revision.")
    down.add_argument("revision")
    sub.add_parser("heads", help="Display current available heads across enabled modules.")
    sub.add_parser("current", help="Display current applied revision(s).")

    args = parser.parse_args(list(argv) if argv is not None else None)
    cfg, _ = build_alembic_config(
        alembic_ini=args.config,
        mt_scope=MultiTenantMigrationScope(str(args.mt_scope)),
    )
    handler = _MIGRATE_COMMANDS[str(args.cmd)]
    handler(cfg, args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
