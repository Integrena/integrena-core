"""Core Platform Engine operational PostgreSQL 16 schema (ZERO vertical tables, ZERO tenant_id).

Revision ID: platform_0001
Revises:
Create Date: 2026-12-07 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "platform_0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _updated_at_column() -> sa.Column[datetime]:
    return sa.Column(
        "updated_at_utc",
        sa.DateTime(timezone=True),
        nullable=False,
        server_default=sa.text("now()"),
    )


def upgrade() -> None:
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


def downgrade() -> None:
    op.drop_table("policies", if_exists=True)
    op.drop_table("webhook_event_routes", if_exists=True)
    op.drop_table("webhook_endpoints", if_exists=True)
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
    op.drop_table("global_entity_map", if_exists=True)
    op.drop_table("raw_event_audit", if_exists=True)
    op.drop_table("replay_ledger", if_exists=True)
    op.drop_table("trace_events", if_exists=True)
    op.drop_table("audit_log", if_exists=True)
    op.drop_table("delivery_ledger", if_exists=True)
