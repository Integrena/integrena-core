"""Control Plane identity directory tables (users, external identities, domain routes, trusted issuers)."""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "identity_cp_0001"
down_revision: str | tuple[str, ...] | None = None
branch_labels: str | Sequence[str] | None = ("identity_control_plane",)
depends_on: str | Sequence[str] | None = None


def _json_type() -> sa.JSON:
    return sa.JSON().with_variant(postgresql.JSONB(), "postgresql")


def upgrade() -> None:
    op.create_table(
        "control_users",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("email", sa.String(length=320), nullable=False),
        sa.Column("display_name", sa.String(length=255), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="active"),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("email", name="uq_control_users_email"),
    )

    op.create_table(
        "control_external_identities",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column(
            "user_id",
            sa.String(length=128),
            sa.ForeignKey("control_users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("idp_issuer", sa.String(length=512), nullable=False),
        sa.Column("idp_subject", sa.String(length=255), nullable=False),
        sa.Column("idp_realm_name", sa.String(length=128), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "idp_issuer",
            "idp_subject",
            name="uq_control_external_identities_issuer_subject",
        ),
    )

    op.create_table(
        "control_email_domain_routes",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("domain", sa.String(length=255), nullable=False),
        sa.Column("tenant_id", sa.String(length=64), nullable=False),
        sa.Column("idp_issuer", sa.String(length=512), nullable=False),
        sa.Column("idp_realm_name", sa.String(length=128), nullable=False),
        sa.Column("sso_enforced", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("verified_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("domain", name="uq_control_email_domain_routes_domain"),
    )

    op.create_table(
        "control_trusted_issuers",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("issuer_url", sa.String(length=512), nullable=False),
        sa.Column("jwks_uri", sa.Text(), nullable=True),
        sa.Column("allowed_audiences", _json_type(), nullable=False),
        sa.Column("allowed_azp", _json_type(), nullable=False),
        sa.Column("host_header_override", sa.String(length=255), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("issuer_url", name="uq_control_trusted_issuers_url"),
    )

    op.create_table(
        "control_identity_outbox_events",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("aggregate_id", sa.String(length=128), nullable=False),
        sa.Column("payload_json", sa.Text(), nullable=False),
        sa.Column("occurred_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("control_identity_outbox_events")
    op.drop_table("control_trusted_issuers")
    op.drop_table("control_email_domain_routes")
    op.drop_table("control_external_identities")
    op.drop_table("control_users")
