"""Tenancy-free schema for ``sample_saas`` (PG16 RLS overlay attaches tenant_id under MT)."""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "sample_saas_0001"
down_revision: str | tuple[str, ...] | None = None
branch_labels: str | Sequence[str] | None = ("sample_saas",)
depends_on: str | Sequence[str] | None = ("platform_0001",)


def upgrade() -> None:
    op.create_table(
        "sample_workspace_items",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("slug", sa.String(length=64), nullable=False),
        sa.Column("title", sa.String(length=255), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("slug", name="uq_sample_workspace_items_slug"),
    )


def downgrade() -> None:
    op.drop_table("sample_workspace_items")
