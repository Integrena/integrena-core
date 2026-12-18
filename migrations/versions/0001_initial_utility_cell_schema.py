"""Single V1 Utility Cell operational PostgreSQL 16 schema.

Revision ID: 0001_initial_utility_cell
Revises:
Create Date: 2026-12-07 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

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
        sa.Column("service_point_code", sa.String(length=128), nullable=True),
        sa.Column("manufacturer", sa.String(length=128), nullable=True),
        sa.Column("model_code", sa.String(length=128), nullable=True),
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
        sa.Column(
            "has_disconnect_relay",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "lifecycle_status", sa.String(length=32), nullable=False, server_default="ENERGIZED"
        ),
        sa.Column("effective_from_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("effective_to_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("is_current", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("source_connection_id", sa.String(length=64), nullable=True),
        sa.Column("source_event_id", sa.String(length=64), nullable=True),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "lifecycle_status IN ('IN_STOCK', 'INSTALLED', 'ENERGIZED', 'DISCONNECTED', 'REMOVED', 'RETIRED')",
            name="ck_meter_assets_lifecycle",
        ),
        sa.CheckConstraint(
            "(is_current = true AND effective_to_utc IS NULL) "
            "OR (is_current = false AND effective_to_utc IS NOT NULL)",
            name="ck_meter_assets_scd2_current",
        ),
        sa.CheckConstraint(
            "effective_to_utc IS NULL OR effective_to_utc > effective_from_utc",
            name="ck_meter_assets_scd2_window",
        ),
        sa.CheckConstraint("multiplier > 0", name="ck_meter_assets_multiplier_pos"),
        sa.CheckConstraint("register_digits >= 4", name="ck_meter_assets_register_digits"),
        sa.CheckConstraint("btrim(meter_serial) <> ''", name="ck_meter_assets_serial_non_blank"),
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
    op.create_index("ix_meter_assets_service_point_code", "meter_assets", ["service_point_code"])
    op.create_index("ix_meter_assets_lifecycle_status", "meter_assets", ["lifecycle_status"])
    op.create_index("ix_meter_assets_is_current", "meter_assets", ["is_current"])
    op.create_index(
        "ix_meter_assets_source_connection_id", "meter_assets", ["source_connection_id"]
    )
    op.create_index("ix_meter_assets_source_event_id", "meter_assets", ["source_event_id"])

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
        sa.Column("source_connection_id", sa.String(length=64), nullable=True),
        sa.CheckConstraint(
            "status NOT IN ('NORMALIZED', 'DELIVERED') "
            "OR raw_row_count = (valid_row_count + quarantined_row_count + duplicate_row_count)",
            name="ck_batch_zero_loss",
        ),
    )
    op.create_index("ix_batch_manifests_hes_vendor", "batch_manifests", ["hes_vendor"])
    op.create_index(
        "ix_batch_manifests_source_connection_id", "batch_manifests", ["source_connection_id"]
    )
    op.create_index("ix_batch_manifests_correlation_id", "batch_manifests", ["correlation_id"])
    op.create_index("ix_batch_manifests_status", "batch_manifests", ["status"])
    op.create_index(
        "ix_batch_manifests_received_at_id",
        "batch_manifests",
        [sa.text("received_at_utc DESC"), sa.text("id DESC")],
    )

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
        sa.CheckConstraint(
            "status IN ('RUNNING', 'COMPLETED', 'PARTIAL_SLA', 'FAILED')",
            name="ck_extraction_jobs_status",
        ),
        sa.CheckConstraint(
            "delivery_mode IN ('STREAMING', 'CONSOLIDATED')",
            name="ck_extraction_jobs_delivery_mode",
        ),
        sa.CheckConstraint(
            "range_end_utc >= range_start_utc",
            name="ck_extraction_jobs_range",
        ),
        sa.CheckConstraint(
            "total_slices >= 0 AND completed_slices >= 0 AND failed_slices >= 0 "
            "AND completed_slices + failed_slices <= total_slices",
            name="ck_extraction_jobs_counts",
        ),
        sa.CheckConstraint(
            "(status = 'RUNNING' AND completed_at_utc IS NULL) "
            "OR (status <> 'RUNNING' AND completed_at_utc IS NOT NULL)",
            name="ck_extraction_jobs_completion",
        ),
    )
    op.create_index("ix_extraction_jobs_status", "extraction_jobs", ["status"])
    op.create_index(
        "ix_extraction_jobs_created_at_id",
        "extraction_jobs",
        [sa.text("created_at_utc DESC"), sa.text("id DESC")],
    )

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
        sa.CheckConstraint(
            "status IN ('PENDING', 'DISPATCHED', 'RECEIVED', 'DELIVERED', 'FAILED')",
            name="ck_extraction_slices_status",
        ),
        sa.CheckConstraint(
            "slice_end_utc >= slice_start_utc",
            name="ck_extraction_slices_range",
        ),
        sa.CheckConstraint("meter_count >= 0", name="ck_extraction_slices_meter_count"),
        sa.CheckConstraint(
            "(status IN ('DELIVERED', 'FAILED') AND completed_at_utc IS NOT NULL) "
            "OR (status NOT IN ('DELIVERED', 'FAILED') AND completed_at_utc IS NULL)",
            name="ck_extraction_slices_completion",
        ),
    )
    op.create_index("ix_extraction_slices_job_id", "extraction_slices", ["job_id"])
    op.create_index("ix_extraction_slices_status", "extraction_slices", ["status"])
    op.create_index(
        "ix_extraction_slices_batch_manifest_id",
        "extraction_slices",
        ["batch_manifest_id"],
    )
    op.create_index(
        "ix_extraction_slices_open_window",
        "extraction_slices",
        ["hes_vendor", "hes_endpoint_key", "slice_start_utc", "slice_end_utc"],
        postgresql_where=sa.text("status IN ('PENDING', 'DISPATCHED')"),
    )

    op.create_table(
        "delivery_ledger",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("idempotency_key", sa.String(length=256), nullable=False),
        sa.Column("target_system", sa.String(length=64), nullable=False),
        sa.Column("transport", sa.String(length=32), nullable=False),
        sa.Column("source_ref_type", sa.String(length=32), nullable=False),
        sa.Column("source_ref_id", sa.String(length=128), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("lease_expires_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("http_status_code", sa.Integer(), nullable=True),
        sa.Column("external_ack_id", sa.String(length=256), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=False),
        sa.Column("request_payload_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("response_payload_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("outbound_payload_uri", sa.String(length=1024), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_detail", sa.Text(), nullable=True),
        sa.Column("record_count", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("delivered_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('IN_FLIGHT', 'DELIVERED', 'RETRYING', 'FAILED')",
            name="ck_delivery_ledger_status",
        ),
        sa.CheckConstraint(
            "transport IN ('KAFKA', 'OBJECT_CLAIM_CHECK', 'SOAP', 'REST', 'SFTP')",
            name="ck_delivery_ledger_transport",
        ),
        sa.CheckConstraint(
            "btrim(source_ref_type) <> ''",
            name="ck_delivery_ledger_source_ref_type",
        ),
        sa.CheckConstraint("record_count >= 0", name="ck_delivery_ledger_record_count"),
        sa.CheckConstraint("attempt_count >= 1", name="ck_delivery_ledger_attempt_count"),
        sa.CheckConstraint(
            "http_status_code IS NULL OR (http_status_code >= 100 AND http_status_code <= 599)",
            name="ck_delivery_ledger_http_status",
        ),
        sa.CheckConstraint(
            "request_payload_json IS NOT NULL OR outbound_payload_uri IS NOT NULL",
            name="ck_delivery_ledger_payload_ref",
        ),
        sa.CheckConstraint(
            "(status = 'IN_FLIGHT' AND lease_expires_at_utc IS NOT NULL) "
            "OR (status <> 'IN_FLIGHT' AND lease_expires_at_utc IS NULL)",
            name="ck_delivery_ledger_lease",
        ),
        sa.CheckConstraint(
            "(status = 'DELIVERED' AND delivered_at_utc IS NOT NULL) "
            "OR (status <> 'DELIVERED' AND delivered_at_utc IS NULL)",
            name="ck_delivery_ledger_completion",
        ),
        sa.UniqueConstraint("idempotency_key", name="uq_delivery_ledger_idempotency_key"),
    )
    op.create_index("ix_delivery_ledger_target_system", "delivery_ledger", ["target_system"])
    op.create_index(
        "ix_delivery_ledger_source_ref",
        "delivery_ledger",
        ["source_ref_type", "source_ref_id", "created_at_utc"],
    )
    op.create_index("ix_delivery_ledger_source_ref_id", "delivery_ledger", ["source_ref_id"])
    op.create_index("ix_delivery_ledger_correlation_id", "delivery_ledger", ["correlation_id"])
    op.create_index("ix_delivery_ledger_status", "delivery_ledger", ["status"])
    op.create_index("ix_delivery_ledger_external_ack_id", "delivery_ledger", ["external_ack_id"])
    op.create_index("ix_delivery_ledger_created_at_utc", "delivery_ledger", ["created_at_utc"])
    op.create_index(
        "ix_delivery_ledger_inflight_lease",
        "delivery_ledger",
        ["lease_expires_at_utc"],
        postgresql_where=sa.text("status = 'IN_FLIGHT'"),
    )
    op.create_index(
        "ix_delivery_ledger_created_at_id",
        "delivery_ledger",
        [sa.text("created_at_utc DESC"), sa.text("id DESC")],
    )
    op.create_index(
        "ix_delivery_ledger_request_payload_gin",
        "delivery_ledger",
        ["request_payload_json"],
        postgresql_using="gin",
        postgresql_ops={"request_payload_json": "jsonb_path_ops"},
        postgresql_where=sa.text("request_payload_json IS NOT NULL"),
    )

    op.create_table(
        "meter_events",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("external_event_id", sa.String(length=128), nullable=False, unique=True),
        sa.Column("meter_serial", sa.String(length=128), nullable=False),
        sa.Column("event_category", sa.String(length=32), nullable=False),
        sa.Column("event_type_code", sa.String(length=64), nullable=True),
        sa.Column("service_point_id", sa.String(length=128), nullable=True),
        sa.Column("transformer_id", sa.String(length=128), nullable=True),
        sa.Column("feeder_id", sa.String(length=128), nullable=True),
        sa.Column("hes_vendor", sa.String(length=64), nullable=False),
        sa.Column("severity", sa.String(length=32), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("details_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("escalation_group_workflow_id", sa.String(length=256), nullable=True),
        sa.Column("escalation_lease_expires_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("detected_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("escalated_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("resolved_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "btrim(external_event_id) <> ''",
            name="ck_meter_events_external_id_non_blank",
        ),
        sa.CheckConstraint(
            "btrim(meter_serial) <> ''",
            name="ck_meter_events_meter_serial_non_blank",
        ),
        sa.CheckConstraint(
            "btrim(hes_vendor) <> ''",
            name="ck_meter_events_hes_vendor_non_blank",
        ),
        sa.CheckConstraint(
            "event_type_code IS NULL OR btrim(event_type_code) <> ''",
            name="ck_meter_events_type_code_non_blank",
        ),
        sa.CheckConstraint(
            "escalation_group_workflow_id IS NULL OR btrim(escalation_group_workflow_id) <> ''",
            name="ck_meter_events_workflow_id_non_blank",
        ),
        sa.CheckConstraint(
            "event_category IN ('OUTAGE', 'TAMPER', 'POWER_QUALITY', 'HARDWARE', 'COMMUNICATION')",
            name="ck_meter_events_category",
        ),
        sa.CheckConstraint(
            "status IN ('OPEN', 'ESCALATING', 'ESCALATED', 'RESOLVED')",
            name="ck_meter_events_status",
        ),
        sa.CheckConstraint(
            "severity IN ('SINGLE_METER', 'TRANSFORMER', 'FEEDER')",
            name="ck_meter_events_severity",
        ),
        sa.CheckConstraint(
            "details_json IS NULL OR jsonb_typeof(details_json) = 'object'",
            name="ck_meter_events_details_object",
        ),
        sa.CheckConstraint(
            "(status = 'ESCALATING' AND escalation_group_workflow_id IS NOT NULL "
            "AND escalation_lease_expires_at_utc IS NOT NULL) "
            "OR (status <> 'ESCALATING' AND escalation_lease_expires_at_utc IS NULL)",
            name="ck_meter_events_lease",
        ),
        sa.CheckConstraint(
            "(status = 'ESCALATED' AND escalation_group_workflow_id IS NOT NULL AND escalated_at_utc IS NOT NULL) "
            "OR (status = 'OPEN' AND escalation_group_workflow_id IS NULL AND escalated_at_utc IS NULL) "
            "OR (status = 'ESCALATING' AND escalated_at_utc IS NULL) "
            "OR (status = 'RESOLVED' AND ("
            "(escalation_group_workflow_id IS NULL AND escalated_at_utc IS NULL) "
            "OR (escalation_group_workflow_id IS NOT NULL AND escalated_at_utc IS NOT NULL)))",
            name="ck_meter_events_escalation",
        ),
        sa.CheckConstraint(
            "(status = 'RESOLVED' AND resolved_at_utc IS NOT NULL) "
            "OR (status <> 'RESOLVED' AND resolved_at_utc IS NULL)",
            name="ck_meter_events_resolution",
        ),
        sa.CheckConstraint(
            "escalated_at_utc IS NULL OR escalated_at_utc >= detected_at_utc",
            name="ck_meter_events_escalate_after_detect",
        ),
        sa.CheckConstraint(
            "resolved_at_utc IS NULL OR resolved_at_utc >= detected_at_utc",
            name="ck_meter_events_resolve_after_detect",
        ),
    )
    op.create_index(
        "ix_meter_events_open_escalation_sweep",
        "meter_events",
        ["event_category", "detected_at_utc", "id"],
        postgresql_where=sa.text("status IN ('OPEN', 'ESCALATING')"),
    )
    op.create_index(
        "ix_meter_events_open_sweep_all",
        "meter_events",
        ["detected_at_utc", "id"],
        postgresql_where=sa.text("status IN ('OPEN', 'ESCALATING')"),
    )
    op.create_index(
        "ix_meter_events_escalating_lease",
        "meter_events",
        ["escalation_lease_expires_at_utc"],
        postgresql_where=sa.text("status = 'ESCALATING'"),
    )
    op.create_index(
        "ix_meter_events_open_by_serial_cat",
        "meter_events",
        ["meter_serial", "event_category"],
        postgresql_where=sa.text("status IN ('OPEN', 'ESCALATING', 'ESCALATED')"),
    )
    op.create_index("ix_meter_events_meter_serial", "meter_events", ["meter_serial"])
    op.create_index("ix_meter_events_event_category", "meter_events", ["event_category"])
    op.create_index("ix_meter_events_service_point_id", "meter_events", ["service_point_id"])
    op.create_index("ix_meter_events_transformer_id", "meter_events", ["transformer_id"])
    op.create_index("ix_meter_events_feeder_id", "meter_events", ["feeder_id"])
    op.create_index("ix_meter_events_status", "meter_events", ["status"])
    op.create_index(
        "ix_meter_events_detected_at_id",
        "meter_events",
        [sa.text("detected_at_utc DESC"), sa.text("id DESC")],
    )
    op.create_index(
        "ix_meter_events_category_detected_at",
        "meter_events",
        ["event_category", sa.text("detected_at_utc DESC")],
    )
    op.create_index(
        "ix_meter_events_category_escalated_at",
        "meter_events",
        ["event_category", sa.text("escalated_at_utc DESC")],
        postgresql_where=sa.text("escalated_at_utc IS NOT NULL"),
    )
    op.create_index(
        "ix_meter_events_escalation_workflow_id",
        "meter_events",
        ["escalation_group_workflow_id"],
        postgresql_where=sa.text("escalation_group_workflow_id IS NOT NULL"),
    )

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
        sa.CheckConstraint("btrim(actor_subject) <> ''", name="ck_audit_log_actor_non_blank"),
        sa.CheckConstraint("btrim(action) <> ''", name="ck_audit_log_action_non_blank"),
        sa.CheckConstraint(
            "btrim(resource_type) <> ''", name="ck_audit_log_resource_type_non_blank"
        ),
        sa.CheckConstraint("btrim(resource_id) <> ''", name="ck_audit_log_resource_id_non_blank"),
        sa.CheckConstraint("btrim(reason) <> ''", name="ck_audit_log_reason_non_blank"),
    )
    op.create_index("ix_audit_log_actor_subject", "audit_log", ["actor_subject"])
    op.create_index("ix_audit_log_action", "audit_log", ["action"])
    op.create_index("ix_audit_log_resource_type", "audit_log", ["resource_type"])
    op.create_index("ix_audit_log_resource_id", "audit_log", ["resource_id"])
    op.create_index("ix_audit_log_created_at_utc", "audit_log", ["created_at_utc"])
    op.create_index(
        "ix_audit_log_created_at_id",
        "audit_log",
        [sa.text("created_at_utc DESC"), sa.text("id DESC")],
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_audit_log_mutation()
        RETURNS TRIGGER AS $$
        BEGIN
            RAISE EXCEPTION 'audit_log is append-only and immutable';
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_audit_log_immutable
        BEFORE UPDATE OR DELETE ON audit_log
        FOR EACH ROW
        EXECUTE FUNCTION prevent_audit_log_mutation();
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_audit_log_no_truncate
        BEFORE TRUNCATE ON audit_log
        FOR EACH STATEMENT
        EXECUTE FUNCTION prevent_audit_log_mutation();
        """
    )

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
        sa.Column("idempotency_key", sa.String(length=256), nullable=False),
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
        sa.UniqueConstraint("idempotency_key", name="uq_replay_ledger_idempotency_key"),
    )
    op.create_index("ix_replay_ledger_target_id", "replay_ledger", ["target_id"])
    op.create_index("ix_replay_ledger_trace_id", "replay_ledger", ["trace_id"])
    op.create_index("ix_replay_ledger_original_trace_id", "replay_ledger", ["original_trace_id"])
    op.create_index("ix_replay_ledger_correlation_id", "replay_ledger", ["correlation_id"])
    op.create_index("ix_replay_ledger_status", "replay_ledger", ["status"])
    op.create_index("ix_replay_ledger_created_at_utc", "replay_ledger", ["created_at_utc"])

    op.create_table(
        "raw_event_audit",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("source_system", sa.String(length=64), nullable=False),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("external_dedup_key", sa.String(length=256), nullable=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=False),
        sa.Column("payload_bytes", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("http_status_code", sa.Integer(), nullable=True),
        sa.Column("request_payload_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("response_payload_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("bronze_uri", sa.String(length=1024), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("quarantine_reason_code", sa.String(length=64), nullable=True),
        sa.Column(
            "received_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("processed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('RECEIVED', 'NORMALIZED', 'QUARANTINED', 'FAILED', 'REJECTED_UNMAPPED_ROUTE')",
            name="ck_raw_event_audit_status",
        ),
        sa.CheckConstraint("payload_bytes >= 0", name="ck_raw_event_audit_payload_bytes"),
        sa.CheckConstraint(
            "http_status_code IS NULL OR (http_status_code >= 100 AND http_status_code <= 599)",
            name="ck_raw_event_audit_http_status",
        ),
        sa.CheckConstraint(
            "request_payload_json IS NOT NULL OR bronze_uri IS NOT NULL",
            name="ck_raw_event_audit_payload_ref",
        ),
    )
    op.create_index("ix_raw_event_audit_source_system", "raw_event_audit", ["source_system"])
    op.create_index("ix_raw_event_audit_event_type", "raw_event_audit", ["event_type"])
    op.create_index("ix_raw_event_audit_correlation_id", "raw_event_audit", ["correlation_id"])
    op.create_index("ix_raw_event_audit_payload_sha256", "raw_event_audit", ["payload_sha256"])
    op.create_index("ix_raw_event_audit_status", "raw_event_audit", ["status"])
    op.create_index("ix_raw_event_audit_received_at_utc", "raw_event_audit", ["received_at_utc"])
    op.create_index(
        "uq_raw_event_audit_dedup_key",
        "raw_event_audit",
        ["source_system", "event_type", "external_dedup_key"],
        unique=True,
        postgresql_where=sa.text("external_dedup_key IS NOT NULL"),
    )
    op.create_index(
        "ix_raw_event_audit_corr_received_id",
        "raw_event_audit",
        ["correlation_id", sa.text("received_at_utc DESC"), sa.text("id DESC")],
        postgresql_where=sa.text("correlation_id IS NOT NULL"),
    )

    op.create_table(
        "global_entity_map",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("entity_type", sa.String(length=64), nullable=False),
        sa.Column("canonical_id", sa.String(length=128), nullable=False),
        sa.Column("external_system", sa.String(length=64), nullable=False),
        sa.Column("external_id", sa.String(length=256), nullable=False),
        sa.Column("last_synced_hash", sa.String(length=64), nullable=True),
        sa.Column("last_synced_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "btrim(entity_type) <> ''",
            name="ck_gem_entity_type",
        ),
        sa.UniqueConstraint(
            "entity_type",
            "external_system",
            "external_id",
            name="uq_gem_external_lookup",
        ),
        sa.UniqueConstraint(
            "entity_type",
            "canonical_id",
            "external_system",
            name="uq_gem_canonical_lookup",
        ),
    )
    op.create_index("ix_global_entity_map_canonical_id", "global_entity_map", ["canonical_id"])
    op.create_index(
        "ix_global_entity_map_external_system", "global_entity_map", ["external_system"]
    )

    op.create_table(
        "service_orders",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("external_order_id", sa.String(length=128), nullable=False, unique=True),
        sa.Column("service_point_id", sa.String(length=128), nullable=False),
        sa.Column("order_type", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("meter_serial", sa.String(length=128), nullable=True),
        sa.Column("premise_id", sa.String(length=128), nullable=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column(
            "source_event_id",
            sa.String(length=64),
            sa.ForeignKey("raw_event_audit.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("source_connection_id", sa.String(length=64), nullable=True),
        sa.Column(
            "payload_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("requested_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("scheduled_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "status IN ('RECEIVED', 'VALIDATED', 'DISPATCHED', 'COMPLETED', 'FAILED', 'CANCELLED')",
            name="ck_service_orders_status",
        ),
        sa.CheckConstraint(
            "order_type IN ('MOVE_IN', 'MOVE_OUT', 'METER_INSTALL', 'METER_SWAP', 'METER_RETIRE', 'REMOTE_CONNECT', 'REMOTE_DISCONNECT')",
            name="ck_service_orders_type",
        ),
        sa.CheckConstraint(
            "(status = 'COMPLETED' AND completed_at_utc IS NOT NULL) "
            "OR (status <> 'COMPLETED' AND completed_at_utc IS NULL)",
            name="ck_service_orders_completion",
        ),
    )
    op.create_index("ix_service_orders_service_point_id", "service_orders", ["service_point_id"])
    op.create_index("ix_service_orders_order_type", "service_orders", ["order_type"])
    op.create_index("ix_service_orders_status", "service_orders", ["status"])
    op.create_index("ix_service_orders_meter_serial", "service_orders", ["meter_serial"])
    op.create_index("ix_service_orders_correlation_id", "service_orders", ["correlation_id"])
    op.create_index("ix_service_orders_source_event_id", "service_orders", ["source_event_id"])
    op.create_index(
        "ix_service_orders_source_connection_id", "service_orders", ["source_connection_id"]
    )
    op.create_index("ix_service_orders_requested_at_utc", "service_orders", ["requested_at_utc"])

    op.create_table(
        "work_orders",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("external_work_order_id", sa.String(length=128), nullable=False, unique=True),
        sa.Column("service_point_id", sa.String(length=128), nullable=False),
        sa.Column("work_type", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="3"),
        sa.Column("meter_serial", sa.String(length=128), nullable=True),
        sa.Column("premise_id", sa.String(length=128), nullable=True),
        sa.Column("assigned_crew", sa.String(length=128), nullable=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column(
            "source_event_id",
            sa.String(length=64),
            sa.ForeignKey("raw_event_audit.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("source_connection_id", sa.String(length=64), nullable=True),
        sa.Column(
            "payload_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("created_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "status IN ('OPEN', 'ASSIGNED', 'IN_PROGRESS', 'COMPLETED', 'FAILED', 'CANCELLED')",
            name="ck_work_orders_status",
        ),
        sa.CheckConstraint("priority >= 1 AND priority <= 5", name="ck_work_orders_priority"),
        sa.CheckConstraint(
            "(status = 'COMPLETED' AND completed_at_utc IS NOT NULL) "
            "OR (status <> 'COMPLETED' AND completed_at_utc IS NULL)",
            name="ck_work_orders_completion",
        ),
    )
    op.create_index("ix_work_orders_service_point_id", "work_orders", ["service_point_id"])
    op.create_index("ix_work_orders_status", "work_orders", ["status"])
    op.create_index("ix_work_orders_meter_serial", "work_orders", ["meter_serial"])
    op.create_index("ix_work_orders_correlation_id", "work_orders", ["correlation_id"])
    op.create_index("ix_work_orders_source_event_id", "work_orders", ["source_event_id"])
    op.create_index("ix_work_orders_source_connection_id", "work_orders", ["source_connection_id"])
    op.create_index("ix_work_orders_created_at_utc", "work_orders", ["created_at_utc"])

    op.create_table(
        "connections",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("slug", sa.String(length=64), nullable=False),
        sa.Column("name", sa.String(length=128), nullable=False),
        sa.Column("category", sa.String(length=32), nullable=False),
        sa.Column("vendor", sa.String(length=64), nullable=False),
        sa.Column("protocol", sa.String(length=32), nullable=False),
        sa.Column("endpoint_url", sa.String(length=1024), nullable=False),
        sa.Column("auth_type", sa.String(length=32), nullable=False, server_default="NONE"),
        sa.Column("secret_ref", sa.String(length=256), nullable=True),
        sa.Column("mtls_cert_path", sa.String(length=1024), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="ACTIVE"),
        sa.Column(
            "public_config_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("last_tested_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_test_status", sa.String(length=32), nullable=True),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "btrim(category) <> ''",
            name="ck_connections_category",
        ),
        sa.CheckConstraint(
            "protocol IN ('REST', 'SOAP', 'SFTP', 'WEBHOOK', 'KAFKA')",
            name="ck_connections_protocol",
        ),
        sa.CheckConstraint(
            "auth_type IN ('NONE', 'BASIC', 'BEARER_TOKEN', 'MTLS', 'OAUTH2_CC', 'API_KEY', 'HMAC', 'SASL_PLAINTEXT', 'SASL_SSL')",
            name="ck_connections_auth_type",
        ),
        sa.CheckConstraint(
            "status IN ('ACTIVE', 'DISABLED', 'ERROR')",
            name="ck_connections_status",
        ),
        sa.CheckConstraint(
            "last_test_status IS NULL OR last_test_status IN ('HEALTHY', 'UNREACHABLE', 'CERT_ERROR')",
            name="ck_connections_test_status",
        ),
        sa.UniqueConstraint("slug", name="uq_connections_slug"),
    )
    op.create_index("ix_connections_category", "connections", ["category"])
    op.create_index("ix_connections_vendor", "connections", ["vendor"])
    op.create_index("ix_connections_status", "connections", ["status"])

    op.create_table(
        "connection_entities",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "connection_id",
            sa.String(length=64),
            sa.ForeignKey("connections.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("source_entity_name", sa.String(length=128), nullable=False),
        sa.Column("canonical_entity_type", sa.String(length=64), nullable=False),
        sa.Column("is_enabled", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("sync_mode", sa.String(length=32), nullable=False, server_default="MANUAL"),
        sa.Column(
            "sync_strategy", sa.String(length=32), nullable=False, server_default="INCREMENTAL"
        ),
        sa.Column("sync_from", sa.String(length=32), nullable=False, server_default="ALL"),
        sa.Column("sync_from_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("schedule_interval", sa.String(length=64), nullable=True),
        sa.Column("temporal_schedule_id", sa.String(length=256), nullable=True),
        sa.Column(
            "schema_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("checkpoint_cursor", sa.String(length=512), nullable=True),
        sa.Column("total_records_synced", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("last_synced_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "btrim(canonical_entity_type) <> ''",
            name="ck_connection_entities_canonical_type",
        ),
        sa.CheckConstraint(
            "sync_mode IN ('MANUAL', 'SCHEDULED', 'WEBHOOK')",
            name="ck_connection_entities_sync_mode",
        ),
        sa.CheckConstraint(
            "sync_strategy IN ('INCREMENTAL', 'FULL_REFRESH')",
            name="ck_connection_entities_sync_strategy",
        ),
        sa.CheckConstraint(
            "sync_from IN ('ALL', 'LAST_30D', 'LAST_7D', 'LAST_24H', 'CUSTOM')",
            name="ck_connection_entities_sync_from",
        ),
        sa.CheckConstraint(
            "(sync_from = 'CUSTOM' AND sync_from_at_utc IS NOT NULL) OR sync_from <> 'CUSTOM'",
            name="ck_connection_entities_sync_from_at",
        ),
        sa.CheckConstraint(
            "(sync_mode = 'SCHEDULED' AND schedule_interval IS NOT NULL) OR sync_mode <> 'SCHEDULED'",
            name="ck_connection_entities_schedule_interval",
        ),
        sa.CheckConstraint(
            "total_records_synced >= 0",
            name="ck_connection_entities_total_synced",
        ),
        sa.UniqueConstraint(
            "connection_id",
            "source_entity_name",
            name="uq_connection_entities_source",
        ),
    )
    op.create_index(
        "ix_connection_entities_connection_id", "connection_entities", ["connection_id"]
    )

    op.create_table(
        "sync_runs",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "connection_entity_id",
            sa.String(length=64),
            sa.ForeignKey("connection_entities.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("trigger_type", sa.String(length=32), nullable=False),
        sa.Column(
            "sync_strategy", sa.String(length=32), nullable=False, server_default="INCREMENTAL"
        ),
        sa.Column("temporal_workflow_id", sa.String(length=256), nullable=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("records_fetched", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("records_synced", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("records_failed", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("error_detail", sa.Text(), nullable=True),
        sa.Column(
            "started_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "trigger_type IN ('MANUAL', 'SCHEDULED', 'WEBHOOK')",
            name="ck_sync_runs_trigger_type",
        ),
        sa.CheckConstraint(
            "sync_strategy IN ('INCREMENTAL', 'FULL_REFRESH')",
            name="ck_sync_runs_sync_strategy",
        ),
        sa.CheckConstraint(
            "status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'PARTIAL', 'FAILED', 'CANCELED')",
            name="ck_sync_runs_status",
        ),
        sa.CheckConstraint(
            "(status IN ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELED') AND completed_at_utc IS NOT NULL) "
            "OR (status IN ('QUEUED', 'RUNNING') AND completed_at_utc IS NULL)",
            name="ck_sync_runs_completion",
        ),
        sa.CheckConstraint(
            "records_fetched >= 0 AND records_synced >= 0 AND records_failed >= 0",
            name="ck_sync_runs_counts",
        ),
    )
    op.create_index("ix_sync_runs_connection_entity_id", "sync_runs", ["connection_entity_id"])
    op.create_index("ix_sync_runs_temporal_workflow_id", "sync_runs", ["temporal_workflow_id"])
    op.create_index("ix_sync_runs_correlation_id", "sync_runs", ["correlation_id"])
    op.create_index("ix_sync_runs_status", "sync_runs", ["status"])
    op.create_index("ix_sync_runs_started_at_utc", "sync_runs", ["started_at_utc"])

    op.create_table(
        "connection_oauth_tokens",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "connection_id",
            sa.String(length=64),
            sa.ForeignKey("connections.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("access_token_ciphertext", sa.Text(), nullable=False),
        sa.Column("refresh_token_ciphertext", sa.Text(), nullable=True),
        sa.Column("token_type", sa.String(length=32), nullable=False, server_default="Bearer"),
        sa.Column("expires_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint("connection_id", name="uq_connection_oauth_tokens_connection_id"),
    )
    op.create_index(
        "ix_connection_oauth_tokens_expires_at_utc",
        "connection_oauth_tokens",
        ["expires_at_utc"],
    )

    op.create_table(
        "notification_routes",
        sa.Column("id", sa.String(length=64), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("channel", sa.String(length=32), nullable=False),
        sa.Column("min_severity", sa.String(length=16), nullable=False),
        sa.Column(
            "target_audiences",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("endpoint_url", sa.String(length=1024), nullable=True),
        sa.Column("secret_ref", sa.String(length=256), nullable=True),
        sa.Column(
            "channel_config_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("cooldown_seconds", sa.Integer(), nullable=False, server_default=sa.text("900")),
        sa.Column(
            "non_suppressible", sa.Boolean(), nullable=False, server_default=sa.text("false")
        ),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("id", name="pk_notification_routes"),
        sa.CheckConstraint(
            "channel IN ('IN_APP','EMAIL','WEBHOOK','SLACK','TEAMS','PAGERDUTY','LOCAL_SINK')",
            name="ck_notification_routes_channel",
        ),
        sa.CheckConstraint(
            "min_severity IN ('INFO','WARNING','HIGH','CRITICAL')",
            name="ck_notification_routes_min_severity",
        ),
        sa.CheckConstraint(
            "cooldown_seconds >= 0 AND cooldown_seconds <= 86400",
            name="ck_notification_routes_cooldown_bounds",
        ),
        sa.CheckConstraint(
            "(channel NOT IN ('SLACK','TEAMS','PAGERDUTY')) "
            "OR (endpoint_url IS NULL AND secret_ref IS NOT NULL)",
            name="ck_notification_routes_secret_bearing_channels",
        ),
    )
    op.create_index("ix_notification_routes_event_type", "notification_routes", ["event_type"])
    op.create_index("ix_notification_routes_enabled", "notification_routes", ["enabled"])

    op.create_table(
        "notification_templates",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("channel", sa.String(length=32), nullable=False),
        sa.Column("subject_template", sa.Text(), nullable=False),
        sa.Column("body_template", sa.Text(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint(
            "event_type", "channel", name="uq_notification_templates_event_channel"
        ),
        sa.CheckConstraint(
            "channel IN ('IN_APP','EMAIL','WEBHOOK','SLACK','TEAMS','PAGERDUTY','LOCAL_SINK')",
            name="ck_notification_templates_channel",
        ),
    )

    op.create_table(
        "notification_cooldown_buckets",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "route_id",
            sa.String(length=64),
            sa.ForeignKey("notification_routes.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("dedup_key", sa.String(length=256), nullable=False),
        sa.Column("bucket_epoch", sa.BigInteger(), nullable=False),
        sa.Column("first_notification_id", sa.String(length=64), nullable=False),
        sa.Column("suppressed_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "suppressed_count >= 0",
            name="ck_notification_cooldown_buckets_suppressed_non_negative",
        ),
        sa.UniqueConstraint(
            "route_id",
            "dedup_key",
            "bucket_epoch",
            name="uq_notification_cooldown_buckets_key",
        ),
    )
    op.create_index(
        "ix_notification_cooldown_buckets_updated_at",
        "notification_cooldown_buckets",
        ["updated_at"],
    )

    op.create_table(
        "notification_records",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("category", sa.String(length=32), nullable=False),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("title", sa.String(length=256), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("dedup_key", sa.String(length=256), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("source_service", sa.String(length=128), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column("deep_link_path", sa.String(length=512), nullable=True),
        sa.Column(
            "payload_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "target_audiences",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("recipient_subject", sa.String(length=256), nullable=True),
        sa.Column("suppressed_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column(
            "non_suppressible", sa.Boolean(), nullable=False, server_default=sa.text("false")
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "category IN ('OUTAGE','DATA_QUALITY','SYNC','REPLAY','SECURITY','SYSTEM')",
            name="ck_notification_records_category",
        ),
        sa.CheckConstraint(
            "severity IN ('INFO','WARNING','HIGH','CRITICAL')",
            name="ck_notification_records_severity",
        ),
        sa.CheckConstraint(
            "suppressed_count >= 0",
            name="ck_notification_records_suppressed_non_negative",
        ),
        sa.UniqueConstraint("idempotency_key", name="uq_notification_records_idempotency_key"),
    )
    op.create_index("ix_notification_records_event_type", "notification_records", ["event_type"])
    op.create_index("ix_notification_records_category", "notification_records", ["category"])
    op.create_index("ix_notification_records_severity", "notification_records", ["severity"])
    op.create_index("ix_notification_records_dedup_key", "notification_records", ["dedup_key"])
    op.create_index(
        "ix_notification_records_correlation_id", "notification_records", ["correlation_id"]
    )
    op.create_index(
        "ix_notification_records_recipient_subject", "notification_records", ["recipient_subject"]
    )
    op.create_index(
        "ix_notification_records_created_desc",
        "notification_records",
        [sa.text("created_at DESC")],
    )
    op.create_index(
        "ix_notification_records_audiences_gin",
        "notification_records",
        ["target_audiences"],
        postgresql_using="gin",
    )

    op.create_table(
        "notification_deliveries",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "notification_id",
            sa.String(length=64),
            sa.ForeignKey("notification_records.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "route_id",
            sa.String(length=64),
            sa.ForeignKey("notification_routes.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("route_name", sa.String(length=160), nullable=False),
        sa.Column("channel", sa.String(length=32), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("error_code", sa.String(length=128), nullable=True),
        sa.Column("error_message", sa.String(length=512), nullable=True),
        sa.Column("external_message_id", sa.String(length=256), nullable=True),
        sa.Column("rendered_title", sa.String(length=256), nullable=True),
        sa.Column("rendered_body", sa.Text(), nullable=True),
        sa.Column("last_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "channel IN ('IN_APP','EMAIL','WEBHOOK','SLACK','TEAMS','PAGERDUTY','LOCAL_SINK')",
            name="ck_notification_deliveries_channel",
        ),
        sa.CheckConstraint(
            "status IN ('PENDING','DELIVERED','FAILED')",
            name="ck_notification_deliveries_status",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_notification_deliveries_attempt_non_negative",
        ),
    )
    op.create_index(
        "ix_notification_deliveries_notification_id",
        "notification_deliveries",
        ["notification_id"],
    )
    op.create_index("ix_notification_deliveries_route_id", "notification_deliveries", ["route_id"])
    op.create_index("ix_notification_deliveries_channel", "notification_deliveries", ["channel"])
    op.create_index("ix_notification_deliveries_status", "notification_deliveries", ["status"])
    op.create_index(
        "ix_notification_deliveries_status_created",
        "notification_deliveries",
        ["status", "created_at"],
    )

    op.create_table(
        "notification_inbox_states",
        sa.Column(
            "id",
            sa.String(length=64),
            primary_key=True,
            server_default=sa.text("'nis_' || replace(gen_random_uuid()::text, '-', '')"),
        ),
        sa.Column(
            "notification_id",
            sa.String(length=64),
            sa.ForeignKey("notification_records.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("user_subject", sa.String(length=256), nullable=False),
        sa.Column("read_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("dismissed_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint(
            "notification_id",
            "user_subject",
            name="uq_notification_inbox_states_key",
        ),
    )

    op.create_table(
        "notification_user_preferences",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("user_subject", sa.String(length=256), nullable=False),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("channel", sa.String(length=32), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "channel IN ('IN_APP','EMAIL','WEBHOOK','SLACK','TEAMS','PAGERDUTY','LOCAL_SINK')",
            name="ck_notification_user_prefs_channel",
        ),
        sa.UniqueConstraint(
            "user_subject",
            "event_type",
            "channel",
            name="uq_notification_user_prefs_key",
        ),
    )

    _create_master_data_tables()
    _create_unified_ingress_and_command_tables()
    _create_lineage_foreign_keys()


def _lineage_columns() -> list[sa.Column[str]]:
    return [
        sa.Column(
            "source_connection_id",
            sa.String(length=64),
            sa.ForeignKey("connections.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "source_event_id",
            sa.String(length=64),
            sa.ForeignKey("raw_event_audit.id", ondelete="SET NULL"),
            nullable=True,
        ),
    ]


def _updated_at_column() -> sa.Column[datetime]:
    return sa.Column(
        "updated_at_utc",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.text("now()"),
    )


def _create_lineage_indexes(table: str) -> None:
    op.create_index(f"ix_{table}_source_connection_id", table, ["source_connection_id"])
    op.create_index(f"ix_{table}_source_event_id", table, ["source_event_id"])


def _create_master_data_tables() -> None:
    """IEC 61968 CIM master tables referencing each other by business keys (no cross-entity FKs)."""
    op.create_table(
        "consumers",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("account_number", sa.String(length=128), nullable=False, unique=True),
        sa.Column("full_name", sa.String(length=256), nullable=False),
        sa.Column(
            "consumer_type", sa.String(length=32), nullable=False, server_default="RESIDENTIAL"
        ),
        sa.Column("email", sa.String(length=256), nullable=True),
        sa.Column("phone", sa.String(length=64), nullable=True),
        sa.Column("billing_cycle", sa.String(length=32), nullable=True),
        sa.Column(
            "lifecycle_status", sa.String(length=32), nullable=False, server_default="ACTIVE"
        ),
        sa.Column("is_life_support", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column(
            "is_critical_infrastructure",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("effective_from_utc", sa.DateTime(timezone=True), nullable=True),
        *_lineage_columns(),
        _updated_at_column(),
        sa.CheckConstraint("btrim(account_number) <> ''", name="ck_consumers_account_non_blank"),
        sa.CheckConstraint("btrim(full_name) <> ''", name="ck_consumers_name_non_blank"),
        sa.CheckConstraint(
            "consumer_type IN ('RESIDENTIAL', 'COMMERCIAL', 'INDUSTRIAL', 'MUNICIPAL')",
            name="ck_consumers_type",
        ),
        sa.CheckConstraint(
            "lifecycle_status IN ('PENDING', 'ACTIVE', 'MOVE_OUT', 'SUSPENDED', 'CLOSED')",
            name="ck_consumers_lifecycle",
        ),
    )
    op.create_index("ix_consumers_lifecycle_status", "consumers", ["lifecycle_status"])
    op.create_index(
        "ix_consumers_updated_at", "consumers", [sa.text("updated_at_utc DESC"), "account_number"]
    )
    _create_lineage_indexes("consumers")

    op.create_table(
        "premises",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("premise_code", sa.String(length=128), nullable=False, unique=True),
        sa.Column("street_address", sa.String(length=512), nullable=True),
        sa.Column("city", sa.String(length=128), nullable=True),
        sa.Column("state_region", sa.String(length=64), nullable=True),
        sa.Column("postal_code", sa.String(length=32), nullable=True),
        sa.Column("country_code", sa.String(length=8), nullable=False, server_default="US"),
        sa.Column("premise_type", sa.String(length=32), nullable=True),
        sa.Column("latitude", sa.Numeric(precision=9, scale=6), nullable=True),
        sa.Column("longitude", sa.Numeric(precision=9, scale=6), nullable=True),
        *_lineage_columns(),
        _updated_at_column(),
        sa.CheckConstraint("btrim(premise_code) <> ''", name="ck_premises_code_non_blank"),
        sa.CheckConstraint(
            "premise_type IS NULL OR premise_type IN "
            "('RESIDENTIAL', 'COMMERCIAL', 'INDUSTRIAL', 'SUBSTATION')",
            name="ck_premises_type",
        ),
        sa.CheckConstraint(
            "latitude IS NULL OR (latitude >= -90 AND latitude <= 90)",
            name="ck_premises_latitude_bounds",
        ),
        sa.CheckConstraint(
            "longitude IS NULL OR (longitude >= -180 AND longitude <= 180)",
            name="ck_premises_longitude_bounds",
        ),
    )
    op.create_index(
        "ix_premises_updated_at", "premises", [sa.text("updated_at_utc DESC"), "premise_code"]
    )
    _create_lineage_indexes("premises")

    op.create_table(
        "service_points",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("service_point_code", sa.String(length=128), nullable=False, unique=True),
        sa.Column("premise_code", sa.String(length=128), nullable=True),
        sa.Column("account_number", sa.String(length=128), nullable=True),
        sa.Column(
            "commodity_type", sa.String(length=32), nullable=False, server_default="ELECTRIC"
        ),
        sa.Column("voltage_level", sa.String(length=64), nullable=True),
        sa.Column("service_class", sa.String(length=64), nullable=True),
        sa.Column(
            "lifecycle_status", sa.String(length=32), nullable=False, server_default="ENERGIZED"
        ),
        *_lineage_columns(),
        _updated_at_column(),
        sa.CheckConstraint(
            "btrim(service_point_code) <> ''", name="ck_service_points_code_non_blank"
        ),
        sa.CheckConstraint(
            "commodity_type IN ('ELECTRIC', 'GAS', 'WATER')",
            name="ck_service_points_commodity",
        ),
        sa.CheckConstraint(
            "lifecycle_status IN ('PROVISIONED', 'ENERGIZED', 'DE_ENERGIZED', 'RETIRED')",
            name="ck_service_points_lifecycle",
        ),
    )
    op.create_index("ix_service_points_premise_code", "service_points", ["premise_code"])
    op.create_index("ix_service_points_account_number", "service_points", ["account_number"])
    op.create_index("ix_service_points_lifecycle_status", "service_points", ["lifecycle_status"])
    op.create_index(
        "ix_service_points_updated_at",
        "service_points",
        [sa.text("updated_at_utc DESC"), "service_point_code"],
    )
    _create_lineage_indexes("service_points")

    op.create_table(
        "meter_hes_bindings",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("meter_serial", sa.String(length=128), nullable=False, unique=True),
        sa.Column("hes_vendor", sa.String(length=64), nullable=False),
        sa.Column("hes_endpoint_key", sa.String(length=128), nullable=False),
        sa.Column("hes_device_id", sa.String(length=128), nullable=False),
        sa.Column("protocol", sa.String(length=32), nullable=False, server_default="REST"),
        *_lineage_columns(),
        _updated_at_column(),
        sa.CheckConstraint(
            "btrim(meter_serial) <> ''", name="ck_meter_hes_bindings_serial_non_blank"
        ),
        sa.CheckConstraint(
            "btrim(hes_vendor) <> ''", name="ck_meter_hes_bindings_vendor_non_blank"
        ),
        sa.CheckConstraint(
            "btrim(hes_endpoint_key) <> ''", name="ck_meter_hes_bindings_endpoint_non_blank"
        ),
        sa.CheckConstraint(
            "btrim(hes_device_id) <> ''", name="ck_meter_hes_bindings_device_non_blank"
        ),
    )
    op.create_index(
        "ix_meter_hes_bindings_routing",
        "meter_hes_bindings",
        ["hes_vendor", "hes_endpoint_key", "id"],
    )
    op.create_index(
        "ix_meter_hes_bindings_updated_at",
        "meter_hes_bindings",
        [sa.text("updated_at_utc DESC"), "meter_serial"],
    )
    _create_lineage_indexes("meter_hes_bindings")

    op.create_table(
        "grid_topology",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("service_point_code", sa.String(length=128), nullable=False, unique=True),
        sa.Column("substation_id", sa.String(length=128), nullable=True),
        sa.Column("feeder_id", sa.String(length=128), nullable=True),
        sa.Column("transformer_id", sa.String(length=128), nullable=True),
        sa.Column("phase_configuration", sa.String(length=16), nullable=True),
        *_lineage_columns(),
        _updated_at_column(),
        sa.CheckConstraint(
            "btrim(service_point_code) <> ''", name="ck_grid_topology_sp_code_non_blank"
        ),
        sa.CheckConstraint(
            "phase_configuration IS NULL OR phase_configuration IN "
            "('A', 'B', 'C', 'AB', 'BC', 'CA', 'ABC')",
            name="ck_grid_topology_phase",
        ),
    )
    op.create_index("ix_grid_topology_substation_id", "grid_topology", ["substation_id"])
    op.create_index("ix_grid_topology_feeder_id", "grid_topology", ["feeder_id"])
    op.create_index("ix_grid_topology_transformer_id", "grid_topology", ["transformer_id"])
    op.create_index(
        "ix_grid_topology_updated_at",
        "grid_topology",
        [sa.text("updated_at_utc DESC"), "service_point_code"],
    )
    _create_lineage_indexes("grid_topology")


def _create_unified_ingress_and_command_tables() -> None:
    """Unified DATA+COMMAND webhook ingress, DB-configurable disconnect rules, and device commands."""
    op.create_table(
        "webhook_endpoints",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("endpoint_slug", sa.String(length=64), nullable=False),
        sa.Column("name", sa.String(length=128), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "verification_strategy",
            sa.String(length=32),
            nullable=False,
            server_default="HMAC_SHA256",
        ),
        sa.Column("primary_secret_ref", sa.String(length=256), nullable=True),
        sa.Column("secondary_secret_ref", sa.String(length=256), nullable=True),
        sa.Column("allowed_mtls_subject", sa.String(length=512), nullable=True),
        sa.Column("secret_rotated_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "bound_connection_id",
            sa.String(length=64),
            sa.ForeignKey("connections.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        _updated_at_column(),
        sa.CheckConstraint(
            "verification_strategy IN ('HMAC_SHA256', 'BEARER_TOKEN', 'SHARED_HEADER_SECRET', 'MUTUAL_TLS')",
            name="ck_webhook_endpoints_strategy",
        ),
        sa.CheckConstraint(
            "btrim(endpoint_slug) <> ''", name="ck_webhook_endpoints_slug_non_blank"
        ),
        sa.CheckConstraint("btrim(name) <> ''", name="ck_webhook_endpoints_name_non_blank"),
        sa.CheckConstraint(
            "(verification_strategy = 'MUTUAL_TLS' AND allowed_mtls_subject IS NOT NULL "
            "AND btrim(allowed_mtls_subject) <> '') "
            "OR (verification_strategy IN ('HMAC_SHA256', 'BEARER_TOKEN', 'SHARED_HEADER_SECRET') "
            "AND primary_secret_ref IS NOT NULL AND btrim(primary_secret_ref) <> '')",
            name="ck_webhook_endpoints_auth_credentials",
        ),
        sa.UniqueConstraint("endpoint_slug", name="uq_webhook_endpoints_slug"),
    )
    op.create_index(
        "ix_webhook_endpoints_bound_connection_id",
        "webhook_endpoints",
        ["bound_connection_id"],
    )
    op.create_index("ix_webhook_endpoints_is_active", "webhook_endpoints", ["is_active"])

    op.create_table(
        "webhook_event_routes",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "endpoint_id",
            sa.String(length=64),
            sa.ForeignKey("webhook_endpoints.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("event_pattern", sa.String(length=128), nullable=False),
        sa.Column("payload_semantic", sa.String(length=16), nullable=False),
        sa.Column("dispatch_mode", sa.String(length=32), nullable=False),
        sa.Column("target_ref", sa.String(length=256), nullable=False),
        sa.Column("correlation_key_path", sa.String(length=128), nullable=True),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="100"),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "payload_semantic IN ('DATA', 'COMMAND')",
            name="ck_webhook_routes_semantic",
        ),
        sa.CheckConstraint(
            "dispatch_mode IN ('SYNC_ENTITY', 'START_WORKFLOW', 'SIGNAL_WORKFLOW')",
            name="ck_webhook_routes_dispatch_mode",
        ),
        sa.CheckConstraint(
            "(payload_semantic = 'DATA' AND dispatch_mode = 'SYNC_ENTITY') "
            "OR (payload_semantic = 'COMMAND' AND dispatch_mode IN ('START_WORKFLOW', 'SIGNAL_WORKFLOW'))",
            name="ck_webhook_routes_semantic_dispatch",
        ),
        sa.CheckConstraint(
            "(dispatch_mode = 'SIGNAL_WORKFLOW' AND correlation_key_path IS NOT NULL AND btrim(correlation_key_path) <> '') "
            "OR dispatch_mode <> 'SIGNAL_WORKFLOW'",
            name="ck_webhook_routes_signal_corr_key",
        ),
        sa.CheckConstraint(
            "btrim(event_pattern) <> ''", name="ck_webhook_routes_pattern_non_blank"
        ),
        sa.CheckConstraint("btrim(target_ref) <> ''", name="ck_webhook_routes_target_non_blank"),
        sa.CheckConstraint(
            "priority >= 0 AND priority <= 10000", name="ck_webhook_routes_priority"
        ),
        sa.UniqueConstraint(
            "endpoint_id",
            "event_pattern",
            name="uq_webhook_routes_endpoint_pattern",
        ),
    )
    op.create_index(
        "ix_webhook_event_routes_endpoint_id",
        "webhook_event_routes",
        ["endpoint_id"],
    )

    op.create_table(
        "policies",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("policy_key", sa.String(length=64), nullable=False),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("policy_type", sa.String(length=96), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "scope_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "config_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("updated_by", sa.String(length=128), nullable=False, server_default="SYSTEM"),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        _updated_at_column(),
        sa.CheckConstraint("btrim(policy_key) <> ''", name="ck_policies_key_non_blank"),
        sa.CheckConstraint("btrim(name) <> ''", name="ck_policies_name_non_blank"),
        sa.CheckConstraint("btrim(policy_type) <> ''", name="ck_policies_type_non_blank"),
        sa.CheckConstraint("version >= 1", name="ck_policies_version_pos"),
        sa.CheckConstraint(
            "jsonb_typeof(scope_json) = 'object'",
            name="ck_policies_scope_object",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(config_json) = 'object'",
            name="ck_policies_config_object",
        ),
        sa.UniqueConstraint("policy_key", name="uq_policies_policy_key"),
    )
    op.create_index("ix_policies_type_active", "policies", ["policy_type", "is_active"])

    op.create_table(
        "utility_calendar_events",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("event_date", sa.Date(), nullable=False),
        sa.Column("kind", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=128), nullable=False),
        sa.Column("scope_feeder_id", sa.String(length=128), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "kind IN ('PUBLIC_HOLIDAY', 'FESTIVAL', 'WEATHER_MORATORIUM', 'UTILITY_BLACKOUT')",
            name="ck_utility_calendar_events_kind",
        ),
        sa.CheckConstraint("btrim(name) <> ''", name="ck_utility_calendar_events_name_non_blank"),
    )
    op.create_index(
        "ix_utility_calendar_events_event_date", "utility_calendar_events", ["event_date"]
    )
    op.create_index(
        "ix_utility_calendar_events_scope_feeder_id",
        "utility_calendar_events",
        ["scope_feeder_id"],
    )
    op.create_index(
        "ix_utility_calendar_events_date_active",
        "utility_calendar_events",
        ["event_date", "is_active"],
    )

    op.create_table(
        "device_command_batches",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("external_batch_id", sa.String(length=128), nullable=False),
        sa.Column("source_system", sa.String(length=64), nullable=False),
        sa.Column("source_transport", sa.String(length=16), nullable=False),
        sa.Column("command_type", sa.String(length=32), nullable=False),
        sa.Column("response_mode", sa.String(length=32), nullable=False),
        sa.Column("callback_transport", sa.String(length=16), nullable=False),
        sa.Column("callback_target", sa.String(length=1024), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("temporal_workflow_id", sa.String(length=256), nullable=True),
        sa.Column(
            "raw_event_id",
            sa.String(length=64),
            sa.ForeignKey("raw_event_audit.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("expires_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "policy_key",
            sa.String(length=64),
            nullable=False,
            server_default="credit_disconnect_default",
        ),
        sa.Column("total_count", sa.Integer(), nullable=False),
        sa.Column("succeeded_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("skipped_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("blocked_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("expired_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("cancelled_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "source_transport IN ('WEBHOOK', 'REST', 'KAFKA')",
            name="ck_device_cmd_batches_src_transport",
        ),
        sa.CheckConstraint(
            "callback_transport IN ('WEBHOOK', 'REST', 'KAFKA')",
            name="ck_device_cmd_batches_cb_transport",
        ),
        sa.CheckConstraint(
            "command_type IN ('REMOTE_DISCONNECT', 'REMOTE_RECONNECT', 'ON_DEMAND_READ', 'PING')",
            name="ck_device_cmd_batches_cmd_type",
        ),
        sa.CheckConstraint(
            "response_mode IN ('AGGREGATED_FINAL', 'STREAMING')",
            name="ck_device_cmd_batches_resp_mode",
        ),
        sa.CheckConstraint(
            "status IN ('RECEIVED', 'WAITING_WINDOW', 'PROCESSING', 'COMPLETED', 'PARTIAL', 'EXPIRED', 'CANCELLED')",
            name="ck_device_cmd_batches_status",
        ),
        sa.CheckConstraint(
            "(status IN ('COMPLETED', 'PARTIAL', 'EXPIRED', 'CANCELLED') AND completed_at_utc IS NOT NULL) "
            "OR (status IN ('RECEIVED', 'WAITING_WINDOW', 'PROCESSING') AND completed_at_utc IS NULL)",
            name="ck_device_cmd_batches_completion",
        ),
        sa.CheckConstraint(
            "total_count >= 1 AND succeeded_count >= 0 AND failed_count >= 0 "
            "AND skipped_count >= 0 AND blocked_count >= 0 AND expired_count >= 0 "
            "AND cancelled_count >= 0",
            name="ck_device_cmd_batches_counts",
        ),
        sa.CheckConstraint(
            "succeeded_count + failed_count + skipped_count + blocked_count "
            "+ expired_count + cancelled_count <= total_count",
            name="ck_device_cmd_batches_count_sum",
        ),
    )
    op.create_index(
        "ix_device_command_batches_source_system", "device_command_batches", ["source_system"]
    )
    op.create_index("ix_device_command_batches_status", "device_command_batches", ["status"])
    op.create_index(
        "uq_device_cmd_batches_temporal_wf",
        "device_command_batches",
        ["temporal_workflow_id"],
        unique=True,
        postgresql_where=sa.text("temporal_workflow_id IS NOT NULL"),
    )
    op.create_index(
        "ix_device_command_batches_raw_event_id", "device_command_batches", ["raw_event_id"]
    )
    op.create_index(
        "uq_device_cmd_batches_source_ext",
        "device_command_batches",
        ["source_system", "external_batch_id"],
        unique=True,
    )
    op.create_index(
        "ix_device_cmd_batches_created_at_id",
        "device_command_batches",
        [sa.text("created_at_utc DESC"), sa.text("id DESC")],
    )

    op.create_table(
        "device_commands",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "batch_id",
            sa.String(length=64),
            sa.ForeignKey("device_command_batches.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("external_command_id", sa.String(length=128), nullable=False),
        sa.Column("meter_serial", sa.String(length=128), nullable=False),
        sa.Column("service_point_code", sa.String(length=128), nullable=True),
        sa.Column("account_number", sa.String(length=128), nullable=True),
        sa.Column("hes_vendor", sa.String(length=64), nullable=True),
        sa.Column(
            "hes_connection_id",
            sa.String(length=64),
            sa.ForeignKey("connections.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("hes_transport", sa.String(length=16), nullable=True),
        sa.Column("hes_device_id", sa.String(length=128), nullable=True),
        sa.Column("hes_command_id", sa.String(length=256), nullable=True),
        sa.Column("hes_dispatch_mode", sa.String(length=32), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PENDING"),
        sa.Column("outcome_reason_code", sa.String(length=64), nullable=True),
        sa.Column("outcome_detail", sa.Text(), nullable=True),
        sa.Column(
            "rule_evaluation_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("late_callback_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "hes_delivery_ledger_id",
            sa.String(length=64),
            sa.ForeignKey("delivery_ledger.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "mdm_callback_delivery_id",
            sa.String(length=64),
            sa.ForeignKey("delivery_ledger.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("dispatched_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expires_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "hes_transport IS NULL OR hes_transport IN ('WEBHOOK', 'REST', 'KAFKA')",
            name="ck_device_commands_hes_transport",
        ),
        sa.CheckConstraint(
            "hes_dispatch_mode IS NULL OR hes_dispatch_mode IN ('SYNC_TERMINAL', 'ASYNC_ACCEPTED')",
            name="ck_device_commands_dispatch_mode",
        ),
        sa.CheckConstraint(
            "status IN ('PENDING', 'WAITING_WINDOW', 'DISPATCHED_ASYNC', "
            "'SUCCEEDED', 'FAILED', 'SKIPPED', 'BLOCKED', 'EXPIRED', 'CANCELLED')",
            name="ck_device_commands_status",
        ),
        sa.CheckConstraint(
            "(status IN ('SUCCEEDED', 'FAILED', 'SKIPPED', 'BLOCKED', 'EXPIRED', 'CANCELLED') "
            "AND completed_at_utc IS NOT NULL) "
            "OR (status IN ('PENDING', 'WAITING_WINDOW', 'DISPATCHED_ASYNC') AND completed_at_utc IS NULL)",
            name="ck_device_commands_completion",
        ),
    )
    op.create_index("ix_device_commands_batch_id", "device_commands", ["batch_id"])
    op.create_index("ix_device_commands_meter_serial", "device_commands", ["meter_serial"])
    op.create_index(
        "ix_device_commands_service_point_code", "device_commands", ["service_point_code"]
    )
    op.create_index("ix_device_commands_account_number", "device_commands", ["account_number"])
    op.create_index("ix_device_commands_hes_vendor", "device_commands", ["hes_vendor"])
    op.create_index(
        "ix_device_commands_hes_connection_id", "device_commands", ["hes_connection_id"]
    )
    op.create_index("ix_device_commands_status", "device_commands", ["status"])
    op.create_index(
        "ix_device_commands_hes_delivery_ledger_id", "device_commands", ["hes_delivery_ledger_id"]
    )
    op.create_index(
        "ix_device_commands_mdm_callback_delivery_id",
        "device_commands",
        ["mdm_callback_delivery_id"],
    )
    op.create_index(
        "uq_device_commands_batch_ext",
        "device_commands",
        ["batch_id", "external_command_id"],
        unique=True,
    )
    op.create_index(
        "ix_device_commands_batch_id_id",
        "device_commands",
        ["batch_id", "id"],
    )
    op.create_index(
        "uq_device_commands_hes_lookup",
        "device_commands",
        ["hes_vendor", "hes_command_id"],
        unique=True,
        postgresql_where=sa.text("hes_vendor IS NOT NULL AND hes_command_id IS NOT NULL"),
    )
    op.create_index(
        "ix_device_commands_active_account",
        "device_commands",
        ["account_number", "expires_at_utc", "id"],
        postgresql_where=sa.text("status IN ('PENDING', 'WAITING_WINDOW', 'DISPATCHED_ASYNC')"),
    )


_LINEAGE_FOREIGN_KEYS: tuple[tuple[str, str, str, str], ...] = (
    ("fk_meter_assets_source_connection", "meter_assets", "source_connection_id", "connections"),
    ("fk_meter_assets_source_event", "meter_assets", "source_event_id", "raw_event_audit"),
    (
        "fk_batch_manifests_source_connection",
        "batch_manifests",
        "source_connection_id",
        "connections",
    ),
    (
        "fk_service_orders_source_connection",
        "service_orders",
        "source_connection_id",
        "connections",
    ),
    ("fk_work_orders_source_connection", "work_orders", "source_connection_id", "connections"),
)


def _create_lineage_foreign_keys() -> None:
    """Platform-owned lineage FKs added after referenced tables exist (ON DELETE SET NULL)."""
    for name, table, column, referent in _LINEAGE_FOREIGN_KEYS:
        op.create_foreign_key(name, table, referent, [column], ["id"], ondelete="SET NULL")


def downgrade() -> None:
    for name, table, _column, _referent in _LINEAGE_FOREIGN_KEYS:
        op.drop_constraint(name, table, type_="foreignkey")
    op.drop_table("device_commands", if_exists=True)
    op.drop_table("device_command_batches", if_exists=True)
    op.drop_table("utility_calendar_events", if_exists=True)
    op.drop_table("policies", if_exists=True)
    op.drop_table("webhook_event_routes", if_exists=True)
    op.drop_table("webhook_endpoints", if_exists=True)
    op.drop_table("grid_topology", if_exists=True)
    op.drop_table("meter_hes_bindings", if_exists=True)
    op.drop_table("service_points", if_exists=True)
    op.drop_table("premises", if_exists=True)
    op.drop_table("consumers", if_exists=True)
    op.execute("DROP TRIGGER IF EXISTS trg_audit_log_no_truncate ON audit_log")
    op.execute("DROP TRIGGER IF EXISTS trg_audit_log_immutable ON audit_log")
    op.execute("DROP FUNCTION IF EXISTS prevent_audit_log_mutation()")
    op.drop_table("notification_user_preferences", if_exists=True)
    op.drop_table("notification_inbox_states", if_exists=True)
    op.drop_table("notification_deliveries", if_exists=True)
    op.drop_table("notification_records", if_exists=True)
    op.drop_table("notification_cooldown_buckets", if_exists=True)
    op.drop_table("notification_templates", if_exists=True)
    op.drop_table("notification_routes", if_exists=True)
    op.drop_table("connection_oauth_tokens", if_exists=True)
    op.drop_table("sync_runs", if_exists=True)
    op.drop_table("connection_entities", if_exists=True)
    op.drop_table("connections", if_exists=True)
    op.drop_table("work_orders", if_exists=True)
    op.drop_table("service_orders", if_exists=True)
    op.drop_table("global_entity_map", if_exists=True)
    op.drop_table("raw_event_audit", if_exists=True)
    op.drop_table("replay_ledger", if_exists=True)
    op.drop_table("trace_events", if_exists=True)
    op.drop_table("audit_log", if_exists=True)
    op.drop_table("meter_events", if_exists=True)
    op.drop_table("delivery_ledger", if_exists=True)
    op.drop_table("extraction_slices", if_exists=True)
    op.drop_table("extraction_jobs", if_exists=True)
    op.drop_table("batch_manifests", if_exists=True)
    op.drop_table("meter_assets", if_exists=True)
