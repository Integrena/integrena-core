"""Dynamic multi-branch Alembic migration CLI (`python -m runtime.migrate upgrade heads`)."""

from __future__ import annotations

import argparse
import os
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import MappingProxyType

from alembic import command
from alembic.config import Config

from config import RuntimeSettings
from runtime.loader import EntryPointPort, load_module_manifests, resolve_callable_ref
from runtime.manifest import ModuleManifest

_DEFAULT_ALEMBIC_INI = Path("migrations/alembic.ini")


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


def build_alembic_config(
    *,
    alembic_ini: Path = _DEFAULT_ALEMBIC_INI,
    enabled_modules: Sequence[str] | None = None,
    manifests: Sequence[ModuleManifest] | None = None,
    environ: Mapping[str, str] | None = None,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> tuple[Config, tuple[ModuleManifest, ...]]:
    """Compose an Alembic ``Config`` dynamically injecting enabled module migration directories."""
    if not alembic_ini.is_file():
        raise FileNotFoundError(f"Alembic config not found at '{alembic_ini}'.")

    if manifests is not None:
        resolved_manifests = tuple(manifests)
    else:
        module_names = (
            tuple(enabled_modules)
            if enabled_modules is not None
            else RuntimeSettings.from_env(
                os.environ if environ is None else environ
            ).enabled_modules
        )
        resolved_manifests = load_module_manifests(module_names, entry_points_fn=entry_points_fn)

    load_module_tables(resolved_manifests)

    cfg = Config(str(alembic_ini))
    base_script_loc = cfg.get_main_option("script_location") or str(alembic_ini.parent)
    base_versions_dir = (Path(base_script_loc) / "versions").resolve()
    locations: list[str] = [str(base_versions_dir)]
    seen_locs: set[str] = {str(base_versions_dir)}

    for manifest in resolved_manifests:
        if manifest.migrations_dir is None:
            continue
        mod_dir = manifest.migrations_dir.resolve()
        if not mod_dir.is_dir():
            raise FileNotFoundError(
                f"Module '{manifest.name}' migrations_dir does not exist: '{mod_dir}'."
            )
        loc_str = str(mod_dir)
        if loc_str not in seen_locs:
            seen_locs.add(loc_str)
            locations.append(loc_str)

    cfg.set_main_option("path_separator", "os")
    cfg.set_main_option("version_locations", os.pathsep.join(locations))
    return cfg, resolved_manifests


_MIGRATE_COMMANDS: Mapping[str, Callable[[Config, argparse.Namespace], None]] = MappingProxyType(
    {
        "upgrade": lambda cfg, ns: command.upgrade(cfg, str(ns.revision)),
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
    up = sub.add_parser("upgrade", help="Upgrade database to target revision(s).")
    up.add_argument("revision", nargs="?", default="heads")
    down = sub.add_parser("downgrade", help="Downgrade database to target revision.")
    down.add_argument("revision")
    sub.add_parser("heads", help="Display current available heads across enabled modules.")
    sub.add_parser("current", help="Display current applied revision(s).")

    args = parser.parse_args(list(argv) if argv is not None else None)
    cfg, _ = build_alembic_config(alembic_ini=args.config)
    handler = _MIGRATE_COMMANDS[str(args.cmd)]
    handler(cfg, args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
