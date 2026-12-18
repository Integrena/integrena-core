"""Control-plane Alembic migration manifest registration for identity tables."""

from __future__ import annotations

from pathlib import Path

from runtime.manifest import ControlMigrationsManifest


def build_control_migrations_manifest() -> ControlMigrationsManifest:
    """Expose Control Plane schema migrations for the ``identity`` package."""
    return ControlMigrationsManifest(
        name="identity",
        migrations_dir=(Path(__file__).resolve().parent / "migrations" / "control_versions"),
    )


__all__ = ["build_control_migrations_manifest"]
