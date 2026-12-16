"""Explicit SQLAlchemy 2.0 ORM models for the Energy Utility Cell canonical tables."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


class MeterAssetRecord(Base):
    """Pure SCD Type-2 authoritative meter hardware & metering specification."""

    __tablename__ = "meter_assets"
    __table_args__ = (
        CheckConstraint(
            "lifecycle_status IN ('IN_STOCK', 'INSTALLED', 'ENERGIZED', 'DISCONNECTED', 'REMOVED', 'RETIRED')",
            name="ck_meter_assets_lifecycle",
        ),
        CheckConstraint(
            "(is_current = true AND effective_to_utc IS NULL) "
            "OR (is_current = false AND effective_to_utc IS NOT NULL)",
            name="ck_meter_assets_scd2_current",
        ),
        CheckConstraint(
            "effective_to_utc IS NULL OR effective_to_utc > effective_from_utc",
            name="ck_meter_assets_scd2_window",
        ),
        CheckConstraint("multiplier > 0", name="ck_meter_assets_multiplier_pos"),
        CheckConstraint("register_digits >= 4", name="ck_meter_assets_register_digits"),
        CheckConstraint("btrim(meter_serial) <> ''", name="ck_meter_assets_serial_non_blank"),
        Index(
            "uq_meter_assets_current_serial",
            "meter_serial",
            unique=True,
            postgresql_where=text("is_current = true"),
        ),
        Index(
            "ix_meter_assets_scd2_window",
            "meter_serial",
            "effective_from_utc",
            "effective_to_utc",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    meter_serial: Mapped[str] = mapped_column(String(128), nullable=False)
    service_point_code: Mapped[str | None] = mapped_column(String(128), index=True)
    manufacturer: Mapped[str | None] = mapped_column(String(128))
    model_code: Mapped[str | None] = mapped_column(String(128))
    iana_timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    multiplier: Mapped[Decimal] = mapped_column(
        Numeric(18, 6), nullable=False, default=Decimal("1"), server_default="1"
    )
    register_digits: Mapped[int] = mapped_column(
        Integer, nullable=False, default=5, server_default="5"
    )
    is_solar_bidirectional: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    has_disconnect_relay: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    lifecycle_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ENERGIZED", server_default="ENERGIZED", index=True
    )
    effective_from_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_to_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    is_current: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true"), index=True
    )
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class BatchManifestRecord(Base):
    """AMI Bronze-to-Silver batch manifest with DB-enforced Zero-Loss Reconciliation."""

    __tablename__ = "batch_manifests"
    __table_args__ = (
        CheckConstraint(
            "status NOT IN ('NORMALIZED', 'DELIVERED') "
            "OR raw_row_count = (valid_row_count + quarantined_row_count + duplicate_row_count)",
            name="ck_batch_zero_loss",
        ),
        Index(
            "ix_batch_manifests_received_at_id",
            text("received_at_utc DESC"),
            text("id DESC"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    hes_vendor: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    hes_endpoint_key: Mapped[str] = mapped_column(String(128), nullable=False)
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    bronze_uri: Mapped[str] = mapped_column(String(1024), nullable=False)
    bronze_sha256: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    bronze_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    silver_uri: Mapped[str | None] = mapped_column(String(1024))
    quarantine_uri: Mapped[str | None] = mapped_column(String(1024))
    raw_row_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    valid_row_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    quarantined_row_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    duplicate_row_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    received_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    normalized_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )


class ExtractionJobRecord(Base):
    """Parent MDM multi-HES scatter-gather extraction job."""

    __tablename__ = "extraction_jobs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('RUNNING', 'COMPLETED', 'PARTIAL_SLA', 'FAILED')",
            name="ck_extraction_jobs_status",
        ),
        CheckConstraint(
            "delivery_mode IN ('STREAMING', 'CONSOLIDATED')",
            name="ck_extraction_jobs_delivery_mode",
        ),
        CheckConstraint(
            "range_end_utc >= range_start_utc",
            name="ck_extraction_jobs_range",
        ),
        CheckConstraint(
            "total_slices >= 0 AND completed_slices >= 0 AND failed_slices >= 0 "
            "AND completed_slices + failed_slices <= total_slices",
            name="ck_extraction_jobs_counts",
        ),
        CheckConstraint(
            "(status = 'RUNNING' AND completed_at_utc IS NULL) "
            "OR (status <> 'RUNNING' AND completed_at_utc IS NOT NULL)",
            name="ck_extraction_jobs_completion",
        ),
        Index(
            "ix_extraction_jobs_created_at_id",
            text("created_at_utc DESC"),
            text("id DESC"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    temporal_workflow_id: Mapped[str] = mapped_column(String(256), nullable=False, unique=True)
    requested_by_system: Mapped[str] = mapped_column(String(64), nullable=False)
    range_start_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    range_end_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    delivery_mode: Mapped[str] = mapped_column(String(32), nullable=False)
    total_slices: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    completed_slices: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    failed_slices: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ExtractionSliceRecord(Base):
    """Per-HES extraction slice belonging to a parent ExtractionJob."""

    __tablename__ = "extraction_slices"
    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'DISPATCHED', 'RECEIVED', 'DELIVERED', 'FAILED')",
            name="ck_extraction_slices_status",
        ),
        CheckConstraint(
            "slice_end_utc >= slice_start_utc",
            name="ck_extraction_slices_range",
        ),
        CheckConstraint("meter_count >= 0", name="ck_extraction_slices_meter_count"),
        CheckConstraint(
            "(status IN ('DELIVERED', 'FAILED') AND completed_at_utc IS NOT NULL) "
            "OR (status NOT IN ('DELIVERED', 'FAILED') AND completed_at_utc IS NULL)",
            name="ck_extraction_slices_completion",
        ),
        Index(
            "ix_extraction_slices_open_window",
            "hes_vendor",
            "hes_endpoint_key",
            "slice_start_utc",
            "slice_end_utc",
            postgresql_where=text("status IN ('PENDING', 'DISPATCHED')"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    job_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("extraction_jobs.id", ondelete="CASCADE"), nullable=False, index=True
    )
    hes_vendor: Mapped[str] = mapped_column(String(64), nullable=False)
    hes_endpoint_key: Mapped[str] = mapped_column(String(128), nullable=False)
    slice_start_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    slice_end_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    meter_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    batch_manifest_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("batch_manifests.id", ondelete="SET NULL"), index=True
    )
    last_error_code: Mapped[str | None] = mapped_column(String(64))
    last_error_detail: Mapped[str | None] = mapped_column(Text)
    dispatched_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DeliveryLedgerRecord(Base):
    """Two-phase idempotent outbound delivery receipt ledger with IN_FLIGHT lease tracking."""

    __tablename__ = "delivery_ledger"
    __table_args__ = (
        CheckConstraint(
            "status IN ('IN_FLIGHT', 'DELIVERED', 'RETRYING', 'FAILED')",
            name="ck_delivery_ledger_status",
        ),
        CheckConstraint(
            "transport IN ('KAFKA', 'OBJECT_CLAIM_CHECK', 'SOAP', 'REST', 'SFTP')",
            name="ck_delivery_ledger_transport",
        ),
        CheckConstraint(
            "source_ref_type IN ('BATCH', 'METER_EVENT', 'OUTAGE', 'OUTAGE_CLUSTER', "
            "'METER_ASSET', 'SERVICE_ORDER', 'WORK_ORDER', 'EXTRACTION_SLICE', "
            "'DEVICE_COMMAND', 'DEVICE_COMMAND_BATCH')",
            name="ck_delivery_ledger_source_ref_type",
        ),
        CheckConstraint("record_count >= 0", name="ck_delivery_ledger_record_count"),
        CheckConstraint("attempt_count >= 1", name="ck_delivery_ledger_attempt_count"),
        CheckConstraint(
            "http_status_code IS NULL OR (http_status_code >= 100 AND http_status_code <= 599)",
            name="ck_delivery_ledger_http_status",
        ),
        CheckConstraint(
            "request_payload_json IS NOT NULL OR outbound_payload_uri IS NOT NULL",
            name="ck_delivery_ledger_payload_ref",
        ),
        CheckConstraint(
            "(status = 'IN_FLIGHT' AND lease_expires_at_utc IS NOT NULL) "
            "OR (status <> 'IN_FLIGHT' AND lease_expires_at_utc IS NULL)",
            name="ck_delivery_ledger_lease",
        ),
        CheckConstraint(
            "(status = 'DELIVERED' AND delivered_at_utc IS NOT NULL) "
            "OR (status <> 'DELIVERED' AND delivered_at_utc IS NULL)",
            name="ck_delivery_ledger_completion",
        ),
        Index(
            "ix_delivery_ledger_source_ref",
            "source_ref_type",
            "source_ref_id",
            "created_at_utc",
        ),
        Index("ix_delivery_ledger_source_ref_id", "source_ref_id"),
        Index(
            "ix_delivery_ledger_inflight_lease",
            "lease_expires_at_utc",
            postgresql_where=text("status = 'IN_FLIGHT'"),
        ),
        Index(
            "ix_delivery_ledger_created_at_id",
            text("created_at_utc DESC"),
            text("id DESC"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), nullable=False, unique=True)
    target_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    transport: Mapped[str] = mapped_column(String(32), nullable=False)
    source_ref_type: Mapped[str] = mapped_column(String(32), nullable=False)
    source_ref_id: Mapped[str] = mapped_column(String(128), nullable=False)
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    lease_expires_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    http_status_code: Mapped[int | None] = mapped_column(Integer)
    external_ack_id: Mapped[str | None] = mapped_column(String(256), index=True)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    request_payload_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    response_payload_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    outbound_payload_uri: Mapped[str | None] = mapped_column(String(1024))
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_detail: Mapped[str | None] = mapped_column(Text)
    record_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )
    delivered_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OutageRecordOrm(Base):
    """Outage state table supporting two-phase lease feeder-grouped escalation sweeps."""

    __tablename__ = "outages"
    __table_args__ = (
        CheckConstraint(
            "status IN ('OPEN', 'ESCALATING', 'ESCALATED', 'RESTORED')",
            name="ck_outages_status",
        ),
        CheckConstraint(
            "severity IN ('SINGLE_METER', 'TRANSFORMER', 'FEEDER')",
            name="ck_outages_severity",
        ),
        CheckConstraint(
            "(status = 'ESCALATING' AND escalation_group_workflow_id IS NOT NULL "
            "AND escalation_lease_expires_at_utc IS NOT NULL) "
            "OR (status <> 'ESCALATING' AND escalation_lease_expires_at_utc IS NULL)",
            name="ck_outages_lease",
        ),
        CheckConstraint(
            "(status = 'ESCALATED' AND escalation_group_workflow_id IS NOT NULL AND escalated_at_utc IS NOT NULL) "
            "OR (status = 'OPEN' AND escalation_group_workflow_id IS NULL AND escalated_at_utc IS NULL) "
            "OR (status = 'ESCALATING' AND escalated_at_utc IS NULL) "
            "OR status = 'RESTORED'",
            name="ck_outages_escalation",
        ),
        CheckConstraint(
            "(status = 'RESTORED' AND restored_at_utc IS NOT NULL) "
            "OR (status <> 'RESTORED' AND restored_at_utc IS NULL)",
            name="ck_outages_restoration",
        ),
        CheckConstraint(
            "restored_at_utc IS NULL OR restored_at_utc >= detected_at_utc",
            name="ck_outages_restore_after_detect",
        ),
        Index(
            "ix_outages_open_escalation_sweep",
            "detected_at_utc",
            "id",
            postgresql_where=text("status IN ('OPEN', 'ESCALATING')"),
        ),
        Index(
            "ix_outages_escalating_lease",
            "escalation_lease_expires_at_utc",
            postgresql_where=text("status = 'ESCALATING'"),
        ),
        Index(
            "ix_outages_detected_at_id",
            text("detected_at_utc DESC"),
            text("id DESC"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    external_outage_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    meter_serial: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    service_point_id: Mapped[str | None] = mapped_column(String(128), index=True)
    transformer_id: Mapped[str | None] = mapped_column(String(128), index=True)
    feeder_id: Mapped[str | None] = mapped_column(String(128), index=True)
    hes_vendor: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    escalation_group_workflow_id: Mapped[str | None] = mapped_column(String(256))
    escalation_lease_expires_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    detected_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    escalated_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    restored_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class AuditLogRecord(Base):
    """Immutable operator audit trail for replays, overrides, and administrative actions."""

    __tablename__ = "audit_log"
    __table_args__ = (
        CheckConstraint("btrim(actor_subject) <> ''", name="ck_audit_log_actor_non_blank"),
        CheckConstraint("btrim(action) <> ''", name="ck_audit_log_action_non_blank"),
        CheckConstraint("btrim(resource_type) <> ''", name="ck_audit_log_resource_type_non_blank"),
        CheckConstraint("btrim(resource_id) <> ''", name="ck_audit_log_resource_id_non_blank"),
        CheckConstraint("btrim(reason) <> ''", name="ck_audit_log_reason_non_blank"),
        Index(
            "ix_audit_log_created_at_id",
            text("created_at_utc DESC"),
            text("id DESC"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    actor_subject: Mapped[str] = mapped_column(String(256), nullable=False, index=True)
    action: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    resource_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    metadata_json: Mapped[dict[str, str]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )


class RawEventAuditRecord(Base):
    """Inbound transactional raw request/response audit table (small payloads inline in JSONB)."""

    __tablename__ = "raw_event_audit"
    __table_args__ = (
        CheckConstraint(
            "status IN ('RECEIVED', 'NORMALIZED', 'QUARANTINED', 'FAILED', 'REJECTED_UNMAPPED_ROUTE')",
            name="ck_raw_event_audit_status",
        ),
        CheckConstraint("payload_bytes >= 0", name="ck_raw_event_audit_payload_bytes"),
        CheckConstraint(
            "http_status_code IS NULL OR (http_status_code >= 100 AND http_status_code <= 599)",
            name="ck_raw_event_audit_http_status",
        ),
        CheckConstraint(
            "request_payload_json IS NOT NULL OR bronze_uri IS NOT NULL",
            name="ck_raw_event_audit_payload_ref",
        ),
        Index(
            "uq_raw_event_audit_dedup_key",
            "source_system",
            "event_type",
            "external_dedup_key",
            unique=True,
            postgresql_where=text("external_dedup_key IS NOT NULL"),
        ),
        Index(
            "ix_raw_event_audit_corr_received_id",
            "correlation_id",
            text("received_at_utc DESC"),
            text("id DESC"),
            postgresql_where=text("correlation_id IS NOT NULL"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    external_dedup_key: Mapped[str | None] = mapped_column(String(256))
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    payload_bytes: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    http_status_code: Mapped[int | None] = mapped_column(Integer)
    request_payload_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    response_payload_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    bronze_uri: Mapped[str | None] = mapped_column(String(1024))
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    quarantine_reason_code: Mapped[str | None] = mapped_column(String(64))
    received_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )
    processed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class GlobalEntityMapRecord(Base):
    """Global Entity Map (GEM) crosswalk table mapping canonical entities to N external systems."""

    __tablename__ = "global_entity_map"
    __table_args__ = (
        CheckConstraint(
            "entity_type IN ('CONSUMER', 'PREMISE', 'SERVICE_POINT', 'METER_ASSET', 'GRID_TOPOLOGY', 'SERVICE_ORDER', 'WORK_ORDER', 'OUTAGE')",
            name="ck_gem_entity_type",
        ),
        Index(
            "uq_gem_external_lookup",
            "entity_type",
            "external_system",
            "external_id",
            unique=True,
        ),
        Index(
            "uq_gem_canonical_lookup",
            "entity_type",
            "canonical_id",
            "external_system",
            unique=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    external_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    external_id: Mapped[str] = mapped_column(String(256), nullable=False)
    last_synced_hash: Mapped[str | None] = mapped_column(String(64))
    last_synced_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class ServiceOrderRecord(Base):
    """Authoritative canonical CIS service orders (Move-In/Out, Meter Swap, Connect/Disconnect)."""

    __tablename__ = "service_orders"
    __table_args__ = (
        CheckConstraint(
            "status IN ('RECEIVED', 'VALIDATED', 'DISPATCHED', 'COMPLETED', 'FAILED', 'CANCELLED')",
            name="ck_service_orders_status",
        ),
        CheckConstraint(
            "order_type IN ('MOVE_IN', 'MOVE_OUT', 'METER_INSTALL', 'METER_SWAP', 'METER_RETIRE', 'REMOTE_CONNECT', 'REMOTE_DISCONNECT')",
            name="ck_service_orders_type",
        ),
        CheckConstraint(
            "(status = 'COMPLETED' AND completed_at_utc IS NOT NULL) "
            "OR (status <> 'COMPLETED' AND completed_at_utc IS NULL)",
            name="ck_service_orders_completion",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    external_order_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    service_point_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    order_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    meter_serial: Mapped[str | None] = mapped_column(String(128), index=True)
    premise_id: Mapped[str | None] = mapped_column(String(128))
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    payload_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    requested_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    scheduled_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class WorkOrderRecord(Base):
    """Authoritative canonical field service work orders (Maximo / SAP PM / CIS)."""

    __tablename__ = "work_orders"
    __table_args__ = (
        CheckConstraint(
            "status IN ('OPEN', 'ASSIGNED', 'IN_PROGRESS', 'COMPLETED', 'FAILED', 'CANCELLED')",
            name="ck_work_orders_status",
        ),
        CheckConstraint("priority >= 1 AND priority <= 5", name="ck_work_orders_priority"),
        CheckConstraint(
            "(status = 'COMPLETED' AND completed_at_utc IS NOT NULL) "
            "OR (status <> 'COMPLETED' AND completed_at_utc IS NULL)",
            name="ck_work_orders_completion",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    external_work_order_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    service_point_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    work_type: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=3, server_default="3")
    meter_serial: Mapped[str | None] = mapped_column(String(128), index=True)
    premise_id: Mapped[str | None] = mapped_column(String(128))
    assigned_crew: Mapped[str | None] = mapped_column(String(128))
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    payload_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class ConnectionRecord(Base):
    """Operator-configured utility endpoint connection (secret_ref only, zero plaintext)."""

    __tablename__ = "connections"
    __table_args__ = (
        CheckConstraint(
            "category IN ('HES', 'MDM', 'ERP', 'GIS', 'EAM', 'OMS', 'MESSAGING', 'GATEWAY', 'GENERIC')",
            name="ck_connections_category",
        ),
        CheckConstraint(
            "protocol IN ('REST', 'SOAP', 'SFTP', 'WEBHOOK', 'KAFKA')",
            name="ck_connections_protocol",
        ),
        CheckConstraint(
            "auth_type IN ('NONE', 'BASIC', 'BEARER_TOKEN', 'MTLS', 'OAUTH2_CC', 'API_KEY', 'HMAC', 'SASL_PLAINTEXT', 'SASL_SSL')",
            name="ck_connections_auth_type",
        ),
        CheckConstraint(
            "status IN ('ACTIVE', 'DISABLED', 'ERROR')",
            name="ck_connections_status",
        ),
        CheckConstraint(
            "last_test_status IS NULL OR last_test_status IN ('HEALTHY', 'UNREACHABLE', 'CERT_ERROR')",
            name="ck_connections_test_status",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    slug: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    category: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    vendor: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    protocol: Mapped[str] = mapped_column(String(32), nullable=False)
    endpoint_url: Mapped[str] = mapped_column(String(1024), nullable=False)
    auth_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="NONE", server_default="NONE"
    )
    secret_ref: Mapped[str | None] = mapped_column(String(256))
    mtls_cert_path: Mapped[str | None] = mapped_column(String(1024))
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ACTIVE", server_default="ACTIVE", index=True
    )
    public_config_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    last_tested_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_test_status: Mapped[str | None] = mapped_column(String(32))
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class ConnectionEntityRecord(Base):
    """Discovered and selected entity sync configuration bound to a ConnectionRecord."""

    __tablename__ = "connection_entities"
    __table_args__ = (
        CheckConstraint(
            "canonical_entity_type IN ("
            "'CONSUMER', 'PREMISE', 'SERVICE_POINT', 'METER_ASSET', "
            "'METER_HES_BINDING', 'GRID_TOPOLOGY', 'SERVICE_ORDER', 'WORK_ORDER', 'INTERVAL_READINGS')",
            name="ck_connection_entities_canonical_type",
        ),
        CheckConstraint(
            "sync_mode IN ('MANUAL', 'SCHEDULED', 'WEBHOOK')",
            name="ck_connection_entities_sync_mode",
        ),
        CheckConstraint(
            "sync_strategy IN ('INCREMENTAL', 'FULL_REFRESH')",
            name="ck_connection_entities_sync_strategy",
        ),
        CheckConstraint(
            "sync_from IN ('ALL', 'LAST_30D', 'LAST_7D', 'LAST_24H', 'CUSTOM')",
            name="ck_connection_entities_sync_from",
        ),
        CheckConstraint(
            "(sync_from = 'CUSTOM' AND sync_from_at_utc IS NOT NULL) OR sync_from <> 'CUSTOM'",
            name="ck_connection_entities_sync_from_at",
        ),
        CheckConstraint(
            "(sync_mode = 'SCHEDULED' AND schedule_interval IS NOT NULL) OR sync_mode <> 'SCHEDULED'",
            name="ck_connection_entities_schedule_interval",
        ),
        CheckConstraint(
            "total_records_synced >= 0",
            name="ck_connection_entities_total_synced",
        ),
        Index(
            "uq_connection_entities_source",
            "connection_id",
            "source_entity_name",
            unique=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    connection_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="CASCADE"), nullable=False, index=True
    )
    source_entity_name: Mapped[str] = mapped_column(String(128), nullable=False)
    canonical_entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    is_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    sync_mode: Mapped[str] = mapped_column(
        String(32), nullable=False, default="MANUAL", server_default="MANUAL"
    )
    sync_strategy: Mapped[str] = mapped_column(
        String(32), nullable=False, default="INCREMENTAL", server_default="INCREMENTAL"
    )
    sync_from: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ALL", server_default="ALL"
    )
    sync_from_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    schedule_interval: Mapped[str | None] = mapped_column(String(64))
    temporal_schedule_id: Mapped[str | None] = mapped_column(String(256))
    schema_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    checkpoint_cursor: Mapped[str | None] = mapped_column(String(512))
    total_records_synced: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    last_synced_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class SyncRunRecord(Base):
    """Durable ConnectionEntitySyncWorkflow execution history row per connection entity."""

    __tablename__ = "sync_runs"
    __table_args__ = (
        CheckConstraint(
            "trigger_type IN ('MANUAL', 'SCHEDULED', 'WEBHOOK')",
            name="ck_sync_runs_trigger_type",
        ),
        CheckConstraint(
            "sync_strategy IN ('INCREMENTAL', 'FULL_REFRESH')",
            name="ck_sync_runs_sync_strategy",
        ),
        CheckConstraint(
            "status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'PARTIAL', 'FAILED', 'CANCELED')",
            name="ck_sync_runs_status",
        ),
        CheckConstraint(
            "(status IN ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELED') AND completed_at_utc IS NOT NULL) "
            "OR (status IN ('QUEUED', 'RUNNING') AND completed_at_utc IS NULL)",
            name="ck_sync_runs_completion",
        ),
        CheckConstraint(
            "records_fetched >= 0 AND records_synced >= 0 AND records_failed >= 0",
            name="ck_sync_runs_counts",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    connection_entity_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connection_entities.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    trigger_type: Mapped[str] = mapped_column(String(32), nullable=False)
    sync_strategy: Mapped[str] = mapped_column(
        String(32), nullable=False, default="INCREMENTAL", server_default="INCREMENTAL"
    )
    temporal_workflow_id: Mapped[str | None] = mapped_column(String(256), index=True)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    records_fetched: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    records_synced: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    records_failed: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    error_detail: Mapped[str | None] = mapped_column(Text)
    started_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ConnectionOAuthTokenRecord(Base):
    """Encrypted, row-locked OAuth2 access/refresh token cache scoped per ConnectionRecord."""

    __tablename__ = "connection_oauth_tokens"

    connection_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connections.id", ondelete="CASCADE"),
        primary_key=True,
    )
    access_token_ciphertext: Mapped[str] = mapped_column(Text, nullable=False)
    refresh_token_ciphertext: Mapped[str | None] = mapped_column(Text)
    token_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="Bearer", server_default="Bearer"
    )
    expires_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )


class ConsumerRecord(Base):
    """IEC 61968 CIM authoritative utility Consumer (Customer / Billing Account)."""

    __tablename__ = "consumers"
    __table_args__ = (
        CheckConstraint("btrim(account_number) <> ''", name="ck_consumers_account_non_blank"),
        CheckConstraint("btrim(full_name) <> ''", name="ck_consumers_name_non_blank"),
        CheckConstraint(
            "consumer_type IN ('RESIDENTIAL', 'COMMERCIAL', 'INDUSTRIAL', 'MUNICIPAL')",
            name="ck_consumers_type",
        ),
        CheckConstraint(
            "lifecycle_status IN ('PENDING', 'ACTIVE', 'MOVE_OUT', 'SUSPENDED', 'CLOSED')",
            name="ck_consumers_lifecycle",
        ),
        Index("ix_consumers_updated_at", text("updated_at_utc DESC"), "account_number"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    account_number: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    full_name: Mapped[str] = mapped_column(String(256), nullable=False)
    consumer_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="RESIDENTIAL", server_default="RESIDENTIAL"
    )
    email: Mapped[str | None] = mapped_column(String(256))
    phone: Mapped[str | None] = mapped_column(String(64))
    billing_cycle: Mapped[str | None] = mapped_column(String(32))
    lifecycle_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ACTIVE", server_default="ACTIVE", index=True
    )
    is_life_support: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    is_critical_infrastructure: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    effective_from_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class PremiseRecord(Base):
    """IEC 61968 CIM authoritative physical Premise keyed by business premise_code."""

    __tablename__ = "premises"
    __table_args__ = (
        CheckConstraint("btrim(premise_code) <> ''", name="ck_premises_code_non_blank"),
        CheckConstraint(
            "premise_type IS NULL OR premise_type IN "
            "('RESIDENTIAL', 'COMMERCIAL', 'INDUSTRIAL', 'SUBSTATION')",
            name="ck_premises_type",
        ),
        CheckConstraint(
            "latitude IS NULL OR (latitude >= -90 AND latitude <= 90)",
            name="ck_premises_latitude_bounds",
        ),
        CheckConstraint(
            "longitude IS NULL OR (longitude >= -180 AND longitude <= 180)",
            name="ck_premises_longitude_bounds",
        ),
        Index("ix_premises_updated_at", text("updated_at_utc DESC"), "premise_code"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    premise_code: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    street_address: Mapped[str | None] = mapped_column(String(512))
    city: Mapped[str | None] = mapped_column(String(128))
    state_region: Mapped[str | None] = mapped_column(String(64))
    postal_code: Mapped[str | None] = mapped_column(String(32))
    country_code: Mapped[str] = mapped_column(
        String(8), nullable=False, default="US", server_default="US"
    )
    premise_type: Mapped[str | None] = mapped_column(String(32))
    latitude: Mapped[Decimal | None] = mapped_column(Numeric(9, 6))
    longitude: Mapped[Decimal | None] = mapped_column(Numeric(9, 6))
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class ServicePointRecord(Base):
    """IEC 61968 CIM ServicePoint referencing Premise/Consumer by business keys (no FKs)."""

    __tablename__ = "service_points"
    __table_args__ = (
        CheckConstraint("btrim(service_point_code) <> ''", name="ck_service_points_code_non_blank"),
        CheckConstraint(
            "commodity_type IN ('ELECTRIC', 'GAS', 'WATER')",
            name="ck_service_points_commodity",
        ),
        CheckConstraint(
            "lifecycle_status IN ('PROVISIONED', 'ENERGIZED', 'DE_ENERGIZED', 'RETIRED')",
            name="ck_service_points_lifecycle",
        ),
        Index("ix_service_points_updated_at", text("updated_at_utc DESC"), "service_point_code"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    service_point_code: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    premise_code: Mapped[str | None] = mapped_column(String(128), index=True)
    account_number: Mapped[str | None] = mapped_column(String(128), index=True)
    commodity_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ELECTRIC", server_default="ELECTRIC"
    )
    voltage_level: Mapped[str | None] = mapped_column(String(64))
    service_class: Mapped[str | None] = mapped_column(String(64))
    lifecycle_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ENERGIZED", server_default="ENERGIZED", index=True
    )
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class MeterHesBindingRecord(Base):
    """Operational AMI routing binding mapping meter_serial to its Head-End System endpoint."""

    __tablename__ = "meter_hes_bindings"
    __table_args__ = (
        CheckConstraint("btrim(meter_serial) <> ''", name="ck_meter_hes_bindings_serial_non_blank"),
        CheckConstraint("btrim(hes_vendor) <> ''", name="ck_meter_hes_bindings_vendor_non_blank"),
        CheckConstraint(
            "btrim(hes_endpoint_key) <> ''", name="ck_meter_hes_bindings_endpoint_non_blank"
        ),
        CheckConstraint(
            "btrim(hes_device_id) <> ''", name="ck_meter_hes_bindings_device_non_blank"
        ),
        Index("ix_meter_hes_bindings_routing", "hes_vendor", "hes_endpoint_key", "id"),
        Index("ix_meter_hes_bindings_updated_at", text("updated_at_utc DESC"), "meter_serial"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    meter_serial: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    hes_vendor: Mapped[str] = mapped_column(String(64), nullable=False)
    hes_endpoint_key: Mapped[str] = mapped_column(String(128), nullable=False)
    hes_device_id: Mapped[str] = mapped_column(String(128), nullable=False)
    protocol: Mapped[str] = mapped_column(
        String(32), nullable=False, default="REST", server_default="REST"
    )
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class GridTopologyRecord(Base):
    """GIS electrical connectivity (Substation -> Feeder -> Transformer) keyed by service_point_code."""

    __tablename__ = "grid_topology"
    __table_args__ = (
        CheckConstraint(
            "btrim(service_point_code) <> ''", name="ck_grid_topology_sp_code_non_blank"
        ),
        CheckConstraint(
            "phase_configuration IS NULL OR phase_configuration IN "
            "('A', 'B', 'C', 'AB', 'BC', 'CA', 'ABC')",
            name="ck_grid_topology_phase",
        ),
        Index("ix_grid_topology_updated_at", text("updated_at_utc DESC"), "service_point_code"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    service_point_code: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    substation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    feeder_id: Mapped[str | None] = mapped_column(String(128), index=True)
    transformer_id: Mapped[str | None] = mapped_column(String(128), index=True)
    phase_configuration: Mapped[str | None] = mapped_column(String(16))
    source_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    source_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class WebhookEndpointRecord(Base):
    """Unified passive inbound webhook gateway endpoint with dual-slot secret rotation."""

    __tablename__ = "webhook_endpoints"
    __table_args__ = (
        CheckConstraint(
            "verification_strategy IN ('HMAC_SHA256', 'BEARER_TOKEN', 'SHARED_HEADER_SECRET', 'MUTUAL_TLS')",
            name="ck_webhook_endpoints_strategy",
        ),
        CheckConstraint("btrim(endpoint_slug) <> ''", name="ck_webhook_endpoints_slug_non_blank"),
        CheckConstraint("btrim(name) <> ''", name="ck_webhook_endpoints_name_non_blank"),
        CheckConstraint(
            "(verification_strategy = 'MUTUAL_TLS' AND allowed_mtls_subject IS NOT NULL "
            "AND btrim(allowed_mtls_subject) <> '') "
            "OR (verification_strategy IN ('HMAC_SHA256', 'BEARER_TOKEN', 'SHARED_HEADER_SECRET') "
            "AND primary_secret_ref IS NOT NULL AND btrim(primary_secret_ref) <> '')",
            name="ck_webhook_endpoints_auth_credentials",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    endpoint_slug: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    verification_strategy: Mapped[str] = mapped_column(
        String(32), nullable=False, default="HMAC_SHA256", server_default="HMAC_SHA256"
    )
    primary_secret_ref: Mapped[str | None] = mapped_column(String(256))
    secondary_secret_ref: Mapped[str | None] = mapped_column(String(256))
    allowed_mtls_subject: Mapped[str | None] = mapped_column(String(512))
    secret_rotated_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    bound_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true"), index=True
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class WebhookEventRouteRecord(Base):
    """Multiplexed event route mapping an inbound event pattern to DATA sync or COMMAND execution."""

    __tablename__ = "webhook_event_routes"
    __table_args__ = (
        CheckConstraint(
            "payload_semantic IN ('DATA', 'COMMAND')",
            name="ck_webhook_routes_semantic",
        ),
        CheckConstraint(
            "dispatch_mode IN ('SYNC_ENTITY', 'START_WORKFLOW', 'SIGNAL_WORKFLOW')",
            name="ck_webhook_routes_dispatch_mode",
        ),
        CheckConstraint(
            "(payload_semantic = 'DATA' AND dispatch_mode = 'SYNC_ENTITY') "
            "OR (payload_semantic = 'COMMAND' AND dispatch_mode IN ('START_WORKFLOW', 'SIGNAL_WORKFLOW'))",
            name="ck_webhook_routes_semantic_dispatch",
        ),
        CheckConstraint(
            "(dispatch_mode = 'SIGNAL_WORKFLOW' AND correlation_key_path IS NOT NULL AND btrim(correlation_key_path) <> '') "
            "OR dispatch_mode <> 'SIGNAL_WORKFLOW'",
            name="ck_webhook_routes_signal_corr_key",
        ),
        CheckConstraint("btrim(event_pattern) <> ''", name="ck_webhook_routes_pattern_non_blank"),
        CheckConstraint("btrim(target_ref) <> ''", name="ck_webhook_routes_target_non_blank"),
        CheckConstraint("priority >= 0 AND priority <= 10000", name="ck_webhook_routes_priority"),
        Index(
            "uq_webhook_routes_endpoint_pattern",
            "endpoint_id",
            "event_pattern",
            unique=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    endpoint_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("webhook_endpoints.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    event_pattern: Mapped[str] = mapped_column(String(128), nullable=False)
    payload_semantic: Mapped[str] = mapped_column(String(16), nullable=False)
    dispatch_mode: Mapped[str] = mapped_column(String(32), nullable=False)
    target_ref: Mapped[str] = mapped_column(String(256), nullable=False)
    correlation_key_path: Mapped[str | None] = mapped_column(String(128))
    priority: Mapped[int] = mapped_column(
        Integer, nullable=False, default=100, server_default="100"
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )


class DisconnectPolicyRecord(Base):
    """DB-configurable utility rules governing credit-driven remote meter disconnection."""

    __tablename__ = "disconnect_policies"
    __table_args__ = (
        CheckConstraint("btrim(policy_key) <> ''", name="ck_disconnect_policies_key_non_blank"),
        CheckConstraint(
            "allowed_window_start_local ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$' "
            "AND allowed_window_end_local ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$' "
            "AND allowed_window_end_local > allowed_window_start_local",
            name="ck_disconnect_policies_window_valid",
        ),
        CheckConstraint(
            "friday_cutoff_local IS NULL "
            "OR friday_cutoff_local ~ '^([01][0-9]|2[0-3]):[0-5][0-9]$'",
            name="ck_disconnect_policies_friday_cutoff_valid",
        ),
        CheckConstraint(
            "jsonb_typeof(allowed_weekdays) = 'array' AND jsonb_array_length(allowed_weekdays) >= 1",
            name="ck_disconnect_policies_weekdays_non_empty",
        ),
        CheckConstraint(
            "jsonb_typeof(happy_hour_blackouts) = 'array'",
            name="ck_disconnect_policies_blackouts_array",
        ),
        CheckConstraint("default_command_ttl_minutes >= 1", name="ck_disconnect_policies_ttl_pos"),
        CheckConstraint(
            "max_commands_per_hes_per_min >= 1", name="ck_disconnect_policies_rate_pos"
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    policy_key: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    iana_timezone: Mapped[str] = mapped_column(
        String(64), nullable=False, default="Asia/Kolkata", server_default="Asia/Kolkata"
    )
    allowed_weekdays: Mapped[list[int]] = mapped_column(
        JSONB,
        nullable=False,
        default=lambda: [0, 1, 2, 3, 4],
        server_default=text("'[0,1,2,3,4]'::jsonb"),
    )
    allowed_window_start_local: Mapped[str] = mapped_column(
        String(5), nullable=False, default="09:00", server_default="09:00"
    )
    allowed_window_end_local: Mapped[str] = mapped_column(
        String(5), nullable=False, default="16:00", server_default="16:00"
    )
    friday_cutoff_local: Mapped[str | None] = mapped_column(String(5), default="13:00")
    happy_hour_blackouts: Mapped[list[JsonDict]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    block_holidays: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    block_day_before_holiday: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    block_moratoriums: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    require_payment_recheck: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    block_life_support: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    block_critical_consumers: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    block_active_dispute: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    block_active_outage: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    default_command_ttl_minutes: Mapped[int] = mapped_column(
        Integer, nullable=False, default=240, server_default="240"
    )
    cancel_hes_on_expiry: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    max_commands_per_hes_per_min: Mapped[int] = mapped_column(
        Integer, nullable=False, default=500, server_default="500"
    )
    updated_by: Mapped[str] = mapped_column(
        String(256), nullable=False, default="SYSTEM", server_default="SYSTEM"
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class UtilityCalendarEventRecord(Base):
    """Public holidays, festivals, weather moratoriums, and utility-wide or feeder-scoped blackouts."""

    __tablename__ = "utility_calendar_events"
    __table_args__ = (
        CheckConstraint(
            "kind IN ('PUBLIC_HOLIDAY', 'FESTIVAL', 'WEATHER_MORATORIUM', 'UTILITY_BLACKOUT')",
            name="ck_utility_calendar_events_kind",
        ),
        CheckConstraint("btrim(name) <> ''", name="ck_utility_calendar_events_name_non_blank"),
        Index("ix_utility_calendar_events_date_active", "event_date", "is_active"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    event_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    scope_feeder_id: Mapped[str | None] = mapped_column(String(128), index=True)
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )


class DeviceCommandBatchRecord(Base):
    """Durable multi-meter remote command batch submitted by MDM over Webhook or Kafka."""

    __tablename__ = "device_command_batches"
    __table_args__ = (
        CheckConstraint(
            "source_transport IN ('WEBHOOK', 'REST', 'KAFKA')",
            name="ck_device_cmd_batches_src_transport",
        ),
        CheckConstraint(
            "callback_transport IN ('WEBHOOK', 'REST', 'KAFKA')",
            name="ck_device_cmd_batches_cb_transport",
        ),
        CheckConstraint(
            "command_type IN ('REMOTE_DISCONNECT', 'REMOTE_RECONNECT', 'ON_DEMAND_READ', 'PING')",
            name="ck_device_cmd_batches_cmd_type",
        ),
        CheckConstraint(
            "response_mode IN ('AGGREGATED_FINAL', 'STREAMING')",
            name="ck_device_cmd_batches_resp_mode",
        ),
        CheckConstraint(
            "status IN ('RECEIVED', 'WAITING_WINDOW', 'PROCESSING', 'COMPLETED', 'PARTIAL', 'EXPIRED', 'CANCELLED')",
            name="ck_device_cmd_batches_status",
        ),
        CheckConstraint(
            "(status IN ('COMPLETED', 'PARTIAL', 'EXPIRED', 'CANCELLED') AND completed_at_utc IS NOT NULL) "
            "OR (status IN ('RECEIVED', 'WAITING_WINDOW', 'PROCESSING') AND completed_at_utc IS NULL)",
            name="ck_device_cmd_batches_completion",
        ),
        CheckConstraint(
            "total_count >= 1 AND succeeded_count >= 0 AND failed_count >= 0 "
            "AND skipped_count >= 0 AND blocked_count >= 0 AND expired_count >= 0",
            name="ck_device_cmd_batches_counts",
        ),
        CheckConstraint(
            "succeeded_count + failed_count + skipped_count + blocked_count + expired_count <= total_count",
            name="ck_device_cmd_batches_count_sum",
        ),
        Index(
            "uq_device_cmd_batches_source_ext",
            "source_system",
            "external_batch_id",
            unique=True,
        ),
        Index(
            "uq_device_cmd_batches_temporal_wf",
            "temporal_workflow_id",
            unique=True,
            postgresql_where=text("temporal_workflow_id IS NOT NULL"),
        ),
        Index(
            "ix_device_cmd_batches_created_at_id",
            text("created_at_utc DESC"),
            text("id DESC"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    external_batch_id: Mapped[str] = mapped_column(String(128), nullable=False)
    source_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    source_transport: Mapped[str] = mapped_column(String(16), nullable=False)
    command_type: Mapped[str] = mapped_column(String(32), nullable=False)
    response_mode: Mapped[str] = mapped_column(String(32), nullable=False)
    callback_transport: Mapped[str] = mapped_column(String(16), nullable=False)
    callback_target: Mapped[str | None] = mapped_column(String(1024))
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    temporal_workflow_id: Mapped[str | None] = mapped_column(String(256))
    raw_event_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("raw_event_audit.id", ondelete="SET NULL"), index=True
    )
    expires_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    total_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    succeeded_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    failed_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    skipped_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    blocked_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    expired_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DeviceCommandRecord(Base):
    """Durable per-meter execution record for a remote smart-meter control command."""

    __tablename__ = "device_commands"
    __table_args__ = (
        CheckConstraint(
            "hes_transport IS NULL OR hes_transport IN ('WEBHOOK', 'REST', 'KAFKA')",
            name="ck_device_commands_hes_transport",
        ),
        CheckConstraint(
            "hes_dispatch_mode IS NULL OR hes_dispatch_mode IN ('SYNC_TERMINAL', 'ASYNC_ACCEPTED')",
            name="ck_device_commands_dispatch_mode",
        ),
        CheckConstraint(
            "status IN ('PENDING', 'WAITING_WINDOW', 'DISPATCHED_ASYNC', "
            "'SUCCEEDED', 'FAILED', 'SKIPPED', 'BLOCKED', 'EXPIRED', 'CANCELLED')",
            name="ck_device_commands_status",
        ),
        CheckConstraint(
            "(status IN ('SUCCEEDED', 'FAILED', 'SKIPPED', 'BLOCKED', 'EXPIRED', 'CANCELLED') "
            "AND completed_at_utc IS NOT NULL) "
            "OR (status IN ('PENDING', 'WAITING_WINDOW', 'DISPATCHED_ASYNC') AND completed_at_utc IS NULL)",
            name="ck_device_commands_completion",
        ),
        Index("uq_device_commands_batch_ext", "batch_id", "external_command_id", unique=True),
        Index("ix_device_commands_batch_id_id", "batch_id", "id"),
        Index(
            "uq_device_commands_hes_lookup",
            "hes_vendor",
            "hes_command_id",
            unique=True,
            postgresql_where=text("hes_vendor IS NOT NULL AND hes_command_id IS NOT NULL"),
        ),
        Index(
            "ix_device_commands_active_account",
            "account_number",
            "expires_at_utc",
            "id",
            postgresql_where=text("status IN ('PENDING', 'WAITING_WINDOW', 'DISPATCHED_ASYNC')"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    batch_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("device_command_batches.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    external_command_id: Mapped[str] = mapped_column(String(128), nullable=False)
    meter_serial: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    service_point_code: Mapped[str | None] = mapped_column(String(128), index=True)
    account_number: Mapped[str | None] = mapped_column(String(128), index=True)
    hes_vendor: Mapped[str | None] = mapped_column(String(64), index=True)
    hes_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), index=True
    )
    hes_transport: Mapped[str | None] = mapped_column(String(16))
    hes_device_id: Mapped[str | None] = mapped_column(String(128))
    hes_command_id: Mapped[str | None] = mapped_column(String(256))
    hes_dispatch_mode: Mapped[str | None] = mapped_column(String(32))
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="PENDING", server_default="PENDING", index=True
    )
    outcome_reason_code: Mapped[str | None] = mapped_column(String(64))
    outcome_detail: Mapped[str | None] = mapped_column(Text)
    rule_evaluation_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    late_callback_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    hes_delivery_ledger_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("delivery_ledger.id", ondelete="SET NULL"), index=True
    )
    mdm_callback_delivery_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("delivery_ledger.id", ondelete="SET NULL"), index=True
    )
    dispatched_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
