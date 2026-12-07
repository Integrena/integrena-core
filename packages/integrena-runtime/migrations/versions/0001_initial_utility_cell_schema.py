"""Single V1 Utility Cell operational PostgreSQL 16 schema.

Revision ID: 0001_initial_utility_cell
Revises:
Create Date: 2026-12-07 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial_utility_cell"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "meter_assets",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("meter_serial", sa.String(length=128), nullable=False),
        sa.Column("hes_vendor", sa.String(length=64), nullable=False),
        sa.Column("hes_endpoint_key", sa.String(length=128), nullable=False),
        sa.Column("hes_device_id", sa.String(length=128), nullable=False),
        sa.Column("service_point_id", sa.String(length=128), nullable=True),
        sa.Column("premise_id", sa.String(length=128), nullable=True),
        sa.Column("sap_equipment_id", sa.String(length=128), nullable=True),
        sa.Column("transformer_id", sa.String(length=128), nullable=True),
        sa.Column("feeder_id", sa.String(length=128), nullable=True),
        sa.Column("iana_timezone", sa.String(length=64), nullable=False),
        sa.Column(
            "multiplier",
            sa.Numeric(precision=18, scale=6),
            nullable=False,
            server_default="1",
        ),
        sa.Column("register_digits", sa.Integer(), nullable=False, server_default="5"),
        sa.Column(
            "is_solar_bidirectional",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("effective_from_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("effective_to_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("is_current", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "external_ids",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "uq_meter_assets_current_serial",
        "meter_assets",
        ["meter_serial"],
        unique=True,
        postgresql_where=sa.text("is_current = true"),
    )
    op.create_index(
        "ix_meter_assets_scd2_window",
        "meter_assets",
        ["meter_serial", "effective_from_utc", "effective_to_utc"],
    )
    op.create_index(
        "ix_meter_assets_hes_routing",
        "meter_assets",
        ["hes_vendor", "hes_endpoint_key"],
    )
    op.create_index("ix_meter_assets_service_point_id", "meter_assets", ["service_point_id"])
    op.create_index("ix_meter_assets_sap_equipment_id", "meter_assets", ["sap_equipment_id"])
    op.create_index("ix_meter_assets_transformer_id", "meter_assets", ["transformer_id"])
    op.create_index("ix_meter_assets_feeder_id", "meter_assets", ["feeder_id"])
    op.create_index("ix_meter_assets_is_current", "meter_assets", ["is_current"])

    op.create_table(
        "batch_manifests",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("hes_vendor", sa.String(length=64), nullable=False),
        sa.Column("hes_endpoint_key", sa.String(length=128), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column("bronze_uri", sa.String(length=1024), nullable=False),
        sa.Column("bronze_sha256", sa.String(length=64), nullable=False, unique=True),
        sa.Column("bronze_bytes", sa.BigInteger(), nullable=False),
        sa.Column("silver_uri", sa.String(length=1024), nullable=True),
        sa.Column("quarantine_uri", sa.String(length=1024), nullable=True),
        sa.Column("raw_row_count", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("valid_row_count", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("quarantined_row_count", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("duplicate_row_count", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("received_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("normalized_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status NOT IN ('NORMALIZED', 'DELIVERED') "
            "OR raw_row_count = (valid_row_count + quarantined_row_count + duplicate_row_count)",
            name="ck_batch_zero_loss",
        ),
    )
    op.create_index("ix_batch_manifests_hes_vendor", "batch_manifests", ["hes_vendor"])
    op.create_index("ix_batch_manifests_correlation_id", "batch_manifests", ["correlation_id"])
    op.create_index("ix_batch_manifests_status", "batch_manifests", ["status"])

    op.create_table(
        "extraction_jobs",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=False, unique=True),
        sa.Column("temporal_workflow_id", sa.String(length=256), nullable=False, unique=True),
        sa.Column("requested_by_system", sa.String(length=64), nullable=False),
        sa.Column("range_start_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("range_end_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("delivery_mode", sa.String(length=32), nullable=False),
        sa.Column("total_slices", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("completed_slices", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_slices", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_extraction_jobs_status", "extraction_jobs", ["status"])

    op.create_table(
        "extraction_slices",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "job_id",
            sa.String(length=64),
            sa.ForeignKey("extraction_jobs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("hes_vendor", sa.String(length=64), nullable=False),
        sa.Column("hes_endpoint_key", sa.String(length=128), nullable=False),
        sa.Column("slice_start_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("slice_end_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("meter_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column(
            "batch_manifest_id",
            sa.String(length=64),
            sa.ForeignKey("batch_manifests.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("last_error_code", sa.String(length=64), nullable=True),
        sa.Column("last_error_detail", sa.Text(), nullable=True),
        sa.Column("dispatched_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_extraction_slices_job_id", "extraction_slices", ["job_id"])
    op.create_index("ix_extraction_slices_status", "extraction_slices", ["status"])
    op.create_index(
        "ix_extraction_slices_batch_manifest_id",
        "extraction_slices",
        ["batch_manifest_id"],
    )

    op.create_table(
        "delivery_ledger",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("idempotency_key", sa.String(length=256), nullable=False, unique=True),
        sa.Column("target_system", sa.String(length=64), nullable=False),
        sa.Column("transport", sa.String(length=32), nullable=False),
        sa.Column("source_ref_type", sa.String(length=32), nullable=False),
        sa.Column("source_ref_id", sa.String(length=128), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("http_status_code", sa.Integer(), nullable=True),
        sa.Column("external_ack_id", sa.String(length=256), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=False),
        sa.Column("outbound_payload_uri", sa.String(length=1024), nullable=True),
        sa.Column("record_count", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("delivered_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_delivery_ledger_target_system", "delivery_ledger", ["target_system"])
    op.create_index("ix_delivery_ledger_source_ref_id", "delivery_ledger", ["source_ref_id"])
    op.create_index("ix_delivery_ledger_correlation_id", "delivery_ledger", ["correlation_id"])
    op.create_index("ix_delivery_ledger_status", "delivery_ledger", ["status"])
    op.create_index("ix_delivery_ledger_external_ack_id", "delivery_ledger", ["external_ack_id"])

    op.create_table(
        "outages",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("external_outage_id", sa.String(length=128), nullable=False, unique=True),
        sa.Column("meter_serial", sa.String(length=128), nullable=False),
        sa.Column("service_point_id", sa.String(length=128), nullable=True),
        sa.Column("transformer_id", sa.String(length=128), nullable=True),
        sa.Column("feeder_id", sa.String(length=128), nullable=True),
        sa.Column("hes_vendor", sa.String(length=64), nullable=False),
        sa.Column("severity", sa.String(length=32), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("escalation_group_workflow_id", sa.String(length=256), nullable=True),
        sa.Column("detected_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("escalated_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("restored_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_outages_open_escalation_sweep",
        "outages",
        ["detected_at_utc"],
        postgresql_where=sa.text("status = 'OPEN'"),
    )
    op.create_index("ix_outages_meter_serial", "outages", ["meter_serial"])
    op.create_index("ix_outages_service_point_id", "outages", ["service_point_id"])
    op.create_index("ix_outages_transformer_id", "outages", ["transformer_id"])
    op.create_index("ix_outages_feeder_id", "outages", ["feeder_id"])
    op.create_index("ix_outages_status", "outages", ["status"])

    op.create_table(
        "audit_log",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("actor_subject", sa.String(length=256), nullable=False),
        sa.Column("action", sa.String(length=64), nullable=False),
        sa.Column("resource_type", sa.String(length=64), nullable=False),
        sa.Column("resource_id", sa.String(length=128), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column(
            "metadata_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index("ix_audit_log_actor_subject", "audit_log", ["actor_subject"])
    op.create_index("ix_audit_log_action", "audit_log", ["action"])
    op.create_index("ix_audit_log_resource_id", "audit_log", ["resource_id"])
    op.create_index("ix_audit_log_created_at_utc", "audit_log", ["created_at_utc"])

    op.create_table(
        "trace_events",
        sa.Column("id", sa.String(length=128), primary_key=True),
        sa.Column("trace_id", sa.String(length=128), nullable=False),
        sa.Column("parent_trace_id", sa.String(length=128), nullable=True),
        sa.Column("original_trace_id", sa.String(length=128), nullable=True),
        sa.Column("correlation_id", sa.String(length=255), nullable=True),
        sa.Column("event_type", sa.String(length=100), nullable=False),
        sa.Column("actor", sa.String(length=255), nullable=False, server_default="SYSTEM"),
        sa.Column("metadata_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index("ix_trace_events_trace_id", "trace_events", ["trace_id"])
    op.create_index("ix_trace_events_parent_trace_id", "trace_events", ["parent_trace_id"])
    op.create_index("ix_trace_events_original_trace_id", "trace_events", ["original_trace_id"])
    op.create_index("ix_trace_events_correlation_id", "trace_events", ["correlation_id"])
    op.create_index("ix_trace_events_created_at_utc", "trace_events", ["created_at_utc"])

    op.create_table(
        "replay_ledger",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("idempotency_key", sa.String(length=256), nullable=False, unique=True),
        sa.Column("target_type", sa.String(length=32), nullable=False),
        sa.Column("target_id", sa.String(length=128), nullable=False),
        sa.Column("target_stage", sa.String(length=64), nullable=False),
        sa.Column("trace_id", sa.String(length=128), nullable=False),
        sa.Column("parent_trace_id", sa.String(length=128), nullable=False),
        sa.Column("original_trace_id", sa.String(length=128), nullable=True),
        sa.Column("correlation_id", sa.String(length=255), nullable=True),
        sa.Column("actor", sa.String(length=256), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("payload_sha256", sa.String(length=64), nullable=False),
        sa.Column("payload_override", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("affected_records", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_replay_ledger_target_id", "replay_ledger", ["target_id"])
    op.create_index("ix_replay_ledger_trace_id", "replay_ledger", ["trace_id"])
    op.create_index("ix_replay_ledger_original_trace_id", "replay_ledger", ["original_trace_id"])
    op.create_index("ix_replay_ledger_correlation_id", "replay_ledger", ["correlation_id"])
    op.create_index("ix_replay_ledger_status", "replay_ledger", ["status"])
    op.create_index("ix_replay_ledger_created_at_utc", "replay_ledger", ["created_at_utc"])


def downgrade() -> None:
    op.drop_table("replay_ledger")
    op.drop_table("trace_events")
    op.drop_table("audit_log")
    op.drop_table("outages")
    op.drop_table("delivery_ledger")
    op.drop_table("extraction_slices")
    op.drop_table("extraction_jobs")
    op.drop_table("batch_manifests")
    op.drop_table("meter_assets")
