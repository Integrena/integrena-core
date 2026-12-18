"""Control Plane topology tables for multi-tenant shards, tenant registry, and webhook directory."""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from sharding.domain.constants import VIRTUAL_BUCKET_RING_SIZE

revision: str = "sharding_cp_0001"
down_revision: str | tuple[str, ...] | None = None
branch_labels: str | Sequence[str] | None = ("sharding_control_plane",)
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "control_database_shards",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("writer_dsn", sa.String(length=1024), nullable=False),
        sa.Column("reader_dsn", sa.String(length=1024), nullable=False),
        sa.Column(
            "routing_strategy",
            sa.String(length=50),
            nullable=False,
            server_default="tenant_registry",
        ),
        sa.Column(
            "status",
            sa.String(length=50),
            nullable=False,
            server_default="active",
        ),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("name", name="uq_control_database_shards_name"),
    )

    op.create_table(
        "control_tenants",
        sa.Column("tenant_id", sa.String(length=64), primary_key=True),
        sa.Column("app_slug", sa.String(length=64), primary_key=True),
        sa.Column("root_org_unit_id", sa.String(length=128), nullable=False),
        sa.Column(
            "shard_id",
            sa.String(length=128),
            sa.ForeignKey("control_database_shards.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="active"),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "control_tenant_shards",
        sa.Column("tenant_id", sa.String(length=64), primary_key=True),
        sa.Column("app_slug", sa.String(length=64), primary_key=True),
        sa.Column(
            "shard_id",
            sa.String(length=128),
            sa.ForeignKey("control_database_shards.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("status", sa.String(length=50), nullable=False, server_default="active"),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "control_virtual_buckets",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("app_slug", sa.String(length=64), nullable=False),
        sa.Column("bucket_start", sa.Integer(), nullable=False),
        sa.Column("bucket_end", sa.Integer(), nullable=False),
        sa.Column(
            "shard_id",
            sa.String(length=128),
            sa.ForeignKey("control_database_shards.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "app_slug", "bucket_start", name="uq_control_virtual_buckets_app_start"
        ),
        sa.CheckConstraint(
            f"bucket_start >= 0 AND bucket_end >= bucket_start AND bucket_end < {VIRTUAL_BUCKET_RING_SIZE}",
            name="ck_control_virtual_buckets_bounds",
        ),
    )

    op.create_table(
        "control_webhook_ingress_directory",
        sa.Column("endpoint_slug", sa.String(length=128), primary_key=True),
        sa.Column("tenant_id", sa.String(length=64), nullable=False),
        sa.Column("app_slug", sa.String(length=64), nullable=False),
        sa.Column(
            "is_active",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_control_webhook_ingress_directory_tenant_id",
        "control_webhook_ingress_directory",
        ["tenant_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_control_webhook_ingress_directory_tenant_id",
        table_name="control_webhook_ingress_directory",
    )
    op.drop_table("control_webhook_ingress_directory")
    op.drop_table("control_virtual_buckets")
    op.drop_table("control_tenant_shards")
    op.drop_table("control_tenants")
    op.drop_table("control_database_shards")
