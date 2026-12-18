"""Pure-stdlib PEP 621 entry-point discovery for ``integrena.modules`` (fail-closed)."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from importlib import metadata
from typing import Protocol

from runtime.manifest import (
    ControlMigrationsManifest,
    ModuleManifest,
    TenancyManifest,
)
from seedwork import CallableRef, resolve_callable_ref

MODULE_ENTRY_POINT_GROUP = "integrena.modules"
TENANCY_ENTRY_POINT_GROUP = "integrena.tenancy"
CONTROL_MIGRATIONS_ENTRY_POINT_GROUP = "integrena.control_migrations"


class EntryPointPort(Protocol):
    """Minimal structural Protocol satisfied by stdlib ``importlib.metadata.EntryPoint``."""

    @property
    def name(self) -> str: ...

    @property
    def value(self) -> str: ...

    def load(self) -> object: ...


def load_entry_point_factories(
    group: str,
    requested_names: Sequence[str],
    *,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> tuple[tuple[str, Callable[[], object]], ...]:
    """Resolve requested module factories by entry-point group (fail-closed)."""
    clean_group = group.strip()
    if not clean_group:
        raise ValueError("Entry point group name must be non-empty.")

    normalized_requests: list[str] = []
    seen_requests: set[str] = set()
    for raw_name in requested_names:
        clean = raw_name.strip().lower()
        if not clean:
            raise ValueError("Requested module name must be non-empty.")
        if clean in seen_requests:
            raise ValueError(f"Duplicate requested module '{clean}'.")
        seen_requests.add(clean)
        normalized_requests.append(clean)

    if not normalized_requests:
        return ()

    resolver = (
        entry_points_fn
        if entry_points_fn is not None
        else lambda grp: tuple(metadata.entry_points(group=grp))
    )
    discovered = resolver(clean_group)
    by_name: dict[str, EntryPointPort] = {}
    for ep in discovered:
        ep_name = ep.name.strip().lower()
        if not ep_name:
            raise ValueError(
                f"Entry point in group '{clean_group}' ({ep.value}) has an empty name."
            )
        if ep_name in by_name:
            raise ValueError(
                f"Duplicate entry point '{ep_name}' registered in group '{clean_group}' "
                f"({by_name[ep_name].value} vs {ep.value})."
            )
        by_name[ep_name] = ep

    resolved: list[tuple[str, Callable[[], object]]] = []
    for name in normalized_requests:
        matched_ep = by_name.get(name)
        if matched_ep is None:
            installed = ", ".join(sorted(by_name)) or "<none>"
            raise ValueError(
                f"Requested module '{name}' is not installed in entry point group "
                f"'{clean_group}' (installed: {installed})."
            )
        loaded: object = matched_ep.load()
        if not callable(loaded):
            raise ValueError(
                f"Entry point '{name}' in group '{clean_group}' ({matched_ep.value}) is not callable."
            )
        resolved.append((name, loaded))
    return tuple(resolved)


def load_module_manifests(
    enabled_modules: Sequence[str],
    *,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> tuple[ModuleManifest, ...]:
    """Instantiate and validate ``ModuleManifest`` objects via ``integrena.modules`` entry points."""
    factories = load_entry_point_factories(
        MODULE_ENTRY_POINT_GROUP,
        enabled_modules,
        entry_points_fn=entry_points_fn,
    )
    manifests: list[ModuleManifest] = []
    for requested_name, factory in factories:
        manifest = factory()
        if not isinstance(manifest, ModuleManifest):
            raise TypeError(
                f"Module entry point '{requested_name}' returned {type(manifest).__name__}, "
                "which is not a ModuleManifest."
            )
        if manifest.name != requested_name:
            raise ValueError(
                f"Module entry point '{requested_name}' declared mismatched manifest name "
                f"'{manifest.name}'."
            )
        manifests.append(manifest)
    return tuple(manifests)


def load_tenancy_manifest(
    tenancy_provider: str = "default",
    *,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> TenancyManifest:
    """Instantiate and validate the ``TenancyManifest`` via ``integrena.tenancy`` entry points."""
    factories = load_entry_point_factories(
        TENANCY_ENTRY_POINT_GROUP,
        (tenancy_provider,),
        entry_points_fn=entry_points_fn,
    )
    requested_name, factory = factories[0]
    manifest = factory()
    if not isinstance(manifest, TenancyManifest):
        raise TypeError(
            f"Tenancy entry point '{requested_name}' returned {type(manifest).__name__}, "
            "which is not a TenancyManifest."
        )
    if manifest.name != requested_name:
        raise ValueError(
            f"Tenancy entry point '{requested_name}' declared mismatched manifest name "
            f"'{manifest.name}'."
        )
    return manifest


def load_control_migration_manifests(
    *,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> tuple[ControlMigrationsManifest, ...]:
    """Discover all installed ``ControlMigrationsManifest`` entries via ``integrena.control_migrations``."""
    resolver = (
        entry_points_fn
        if entry_points_fn is not None
        else lambda grp: tuple(metadata.entry_points(group=grp))
    )
    discovered = sorted(
        resolver(CONTROL_MIGRATIONS_ENTRY_POINT_GROUP),
        key=lambda ep: ep.name.strip().lower(),
    )
    manifests: list[ControlMigrationsManifest] = []
    seen_names: set[str] = set()
    for ep in discovered:
        ep_name = ep.name.strip().lower()
        if not ep_name:
            raise ValueError(
                f"Entry point in group '{CONTROL_MIGRATIONS_ENTRY_POINT_GROUP}' "
                f"({ep.value}) has an empty name."
            )
        if ep_name in seen_names:
            raise ValueError(
                f"Duplicate entry point '{ep_name}' registered in group "
                f"'{CONTROL_MIGRATIONS_ENTRY_POINT_GROUP}'."
            )
        seen_names.add(ep_name)
        factory = ep.load()
        if not callable(factory):
            raise ValueError(
                f"Control migrations entry point '{ep_name}' ({ep.value}) is not callable."
            )
        manifest = factory()
        if not isinstance(manifest, ControlMigrationsManifest):
            raise TypeError(
                f"Control migrations entry point '{ep_name}' returned {type(manifest).__name__}, "
                "expected ControlMigrationsManifest."
            )
        if manifest.name != ep_name:
            raise ValueError(
                f"Control migrations entry point '{ep_name}' declared mismatched name "
                f"'{manifest.name}'."
            )
        manifests.append(manifest)
    return tuple(manifests)


__all__ = [
    "CONTROL_MIGRATIONS_ENTRY_POINT_GROUP",
    "MODULE_ENTRY_POINT_GROUP",
    "TENANCY_ENTRY_POINT_GROUP",
    "CallableRef",
    "EntryPointPort",
    "load_control_migration_manifests",
    "load_entry_point_factories",
    "load_module_manifests",
    "load_tenancy_manifest",
    "resolve_callable_ref",
]
