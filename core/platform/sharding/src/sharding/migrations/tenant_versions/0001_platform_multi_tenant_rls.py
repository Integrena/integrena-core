"""Multi-Tenant Data Plane RLS, composite-FK, and named-UQ overlay on top of platform_0001."""

from __future__ import annotations

from collections.abc import Sequence

from sharding.migrations.tenant_overlay import (
    apply_platform_multi_tenant_overlay,
    revert_platform_multi_tenant_overlay,
)

revision: str = "sharding_rls_0001"
down_revision: str | tuple[str, ...] = ("platform_0001",)
branch_labels: str | Sequence[str] | None = ("sharding_rls",)
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    apply_platform_multi_tenant_overlay()


def downgrade() -> None:
    revert_platform_multi_tenant_overlay()
