"""Control Plane SaaS tables (apps, saas tenants, subscriptions, memberships, idempotency, promotions)."""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "control_plane_cp_0001"
down_revision: str | tuple[str, ...] | None = None
branch_labels: str | Sequence[str] | None = ("control_plane_saas",)
depends_on: str | Sequence[str] | None = ("sharding_cp_0001", "identity_cp_0001")


def upgrade() -> None:
    op.create_table(
        "control_apps",
        sa.Column("app_slug", sa.String(length=64), primary_key=True),
        sa.Column("display_name", sa.String(length=255), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("dedicated_only", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )

    op.create_table(
        "control_saas_tenants",
        sa.Column("tenant_id", sa.String(length=64), primary_key=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("slug", sa.String(length=64), nullable=False),
        sa.Column("plan_tier", sa.String(length=32), nullable=False, server_default="free"),
        sa.Column("root_org_unit_id", sa.String(length=128), nullable=False),
        sa.Column(
            "lifecycle_status", sa.String(length=32), nullable=False, server_default="active"
        ),
        sa.Column("idp_issuer", sa.String(length=512), nullable=True),
        sa.Column("idp_realm_name", sa.String(length=128), nullable=True),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("slug", name="uq_control_saas_tenants_slug"),
    )

    op.create_table(
        "control_app_subscriptions",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column(
            "tenant_id",
            sa.String(length=64),
            sa.ForeignKey("control_saas_tenants.tenant_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "app_slug",
            sa.String(length=64),
            sa.ForeignKey("control_apps.app_slug", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("plan_tier", sa.String(length=32), nullable=False),
        sa.Column("shard_id", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="active"),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "tenant_id", "app_slug", name="uq_control_app_subscriptions_tenant_app"
        ),
    )

    op.create_table(
        "control_tenant_memberships",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column(
            "tenant_id",
            sa.String(length=64),
            sa.ForeignKey("control_saas_tenants.tenant_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "user_id",
            sa.String(length=128),
            sa.ForeignKey("control_users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("role_code", sa.String(length=128), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "tenant_id", "user_id", name="uq_control_tenant_memberships_tenant_user"
        ),
    )

    op.create_table(
        "control_idempotency_keys",
        sa.Column("scope_key", sa.String(length=128), primary_key=True),
        sa.Column("operation", sa.String(length=64), primary_key=True),
        sa.Column("idempotency_key", sa.String(length=255), primary_key=True),
        sa.Column("request_payload_sha256", sa.String(length=64), nullable=False),
        sa.Column("response_json", sa.Text(), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "control_cell_promotions",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column(
            "tenant_id",
            sa.String(length=64),
            sa.ForeignKey("control_saas_tenants.tenant_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("target_cell_name", sa.String(length=128), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False, server_default="export_ready"),
        sa.Column("cutover_earliest_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("control_cell_promotions")
    op.drop_table("control_idempotency_keys")
    op.drop_table("control_tenant_memberships")
    op.drop_table("control_app_subscriptions")
    op.drop_table("control_saas_tenants")
    op.drop_table("control_apps")
