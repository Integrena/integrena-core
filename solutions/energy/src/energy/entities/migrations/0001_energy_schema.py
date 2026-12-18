"""Energy vertical operational PostgreSQL 16 schema (dedicated cell branch, ZERO tenant_id).

Revision ID: energy_0001
Revises:
Create Date: 2026-12-07 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "energy_0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = ("energy",)
depends_on: str | Sequence[str] | None = ("platform_0001",)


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
    op.create_index(
        "ix_meter_assets_updated_sort",
        "meter_assets",
        [sa.text("effective_from_utc DESC"), "meter_serial"],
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

    _create_master_data_tables()
    _create_energy_command_tables()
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
        sa.CheckConstraint(
            "protocol IN ('REST', 'SOAP', 'SFTP', 'KAFKA')",
            name="ck_meter_hes_bindings_protocol",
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


def _create_energy_command_tables() -> None:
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
    op.drop_table("grid_topology", if_exists=True)
    op.drop_table("meter_hes_bindings", if_exists=True)
    op.drop_table("service_points", if_exists=True)
    op.drop_table("premises", if_exists=True)
    op.drop_table("consumers", if_exists=True)
    op.drop_table("work_orders", if_exists=True)
    op.drop_table("service_orders", if_exists=True)
    op.drop_table("meter_events", if_exists=True)
    op.drop_table("extraction_slices", if_exists=True)
    op.drop_table("extraction_jobs", if_exists=True)
    op.drop_table("batch_manifests", if_exists=True)
    op.drop_table("meter_assets", if_exists=True)
