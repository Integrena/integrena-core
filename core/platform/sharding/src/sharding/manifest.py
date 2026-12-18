"""Declarative entry-point manifest for multi-tenant runtime isolation (`integrena.tenancy`)."""

from __future__ import annotations

from pathlib import Path

from runtime.manifest import ControlMigrationsManifest, TenancyManifest
from seedwork import CallableRef

_MIGRATIONS_ROOT = Path(__file__).resolve().parent / "migrations"


def build_tenancy_manifest() -> TenancyManifest:
    """Return lightweight TenancyManifest with lazy container-specific factories."""
    return TenancyManifest(
        name="default",
        api_tenancy_factory=CallableRef(
            module_path="sharding.api_bundle.factory",
            attribute_name="build_api_tenancy_bundle",
        ),
        worker_tenancy_factory=CallableRef(
            module_path="sharding.worker_bundle.factory",
            attribute_name="build_worker_tenancy_bundle",
        ),
        module_overlay_factory=CallableRef(
            module_path="sharding.migrations.tenant_overlay",
            attribute_name="apply_module_tenant_overlays",
        ),
        control_migrations_dir=_MIGRATIONS_ROOT / "control_versions",
        tenant_rls_migrations_dir=_MIGRATIONS_ROOT / "tenant_versions",
    )


def build_control_migrations_manifest() -> ControlMigrationsManifest:
    """Return ControlMigrationsManifest for ``sharding_cp_0001`` topology tables."""
    return ControlMigrationsManifest(
        name="sharding",
        migrations_dir=_MIGRATIONS_ROOT / "control_versions",
    )
