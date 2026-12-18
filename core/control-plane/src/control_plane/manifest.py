"""Control-plane Alembic migration manifest registration."""

from __future__ import annotations

from pathlib import Path

from runtime.manifest import ControlMigrationsManifest


def build_control_migrations_manifest() -> ControlMigrationsManifest:
    """Expose Control Plane SaaS schema migrations (``control_plane_cp_0001``)."""
    return ControlMigrationsManifest(
        name="control_plane",
        migrations_dir=(Path(__file__).resolve().parent / "migrations" / "control_versions"),
    )


__all__ = ["build_control_migrations_manifest"]
