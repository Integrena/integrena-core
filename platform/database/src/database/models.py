"""Explicit SQLAlchemy 2.0 ORM models for the Single-Tenant Utility Cell PostgreSQL schema."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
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
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from seedwork import JsonDict


class Base(DeclarativeBase):
    """Single SQLAlchemy metadata root for the Utility Cell operational database."""


def _utc_now() -> datetime:
    return datetime.now(UTC)


class MeterAssetRecord(Base):
    """SCD Type-2 Authoritative Meter-to-HES Asset Directory & Grid Topology."""

    __tablename__ = "meter_assets"
    __table_args__ = (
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
        Index("ix_meter_assets_hes_routing", "hes_vendor", "hes_endpoint_key"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    meter_serial: Mapped[str] = mapped_column(String(128), nullable=False)
    hes_vendor: Mapped[str] = mapped_column(String(64), nullable=False)
    hes_endpoint_key: Mapped[str] = mapped_column(String(128), nullable=False)
    hes_device_id: Mapped[str] = mapped_column(String(128), nullable=False)
    service_point_id: Mapped[str | None] = mapped_column(String(128), index=True)
    premise_id: Mapped[str | None] = mapped_column(String(128))
    sap_equipment_id: Mapped[str | None] = mapped_column(String(128), index=True)
    transformer_id: Mapped[str | None] = mapped_column(String(128), index=True)
    feeder_id: Mapped[str | None] = mapped_column(String(128), index=True)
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
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    effective_from_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_to_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    is_current: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true"), index=True
    )
    external_ids: Mapped[dict[str, str]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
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
        DateTime(timezone=True), nullable=False, default=_utc_now, server_default=text("now()")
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
        default=_utc_now,
        server_default=text("now()"),
        index=True,
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
        server_default=text("now()"),
    )
    delivered_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OutageRecordOrm(Base):
    """Storm outage state table supporting two-phase lease feeder-grouped escalation sweeps."""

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
        default=_utc_now,
        server_default=text("now()"),
        index=True,
    )


class TraceEventRecord(Base):
    """Immutable distributed business trace ledger table for <2s support lineage."""

    __tablename__ = "trace_events"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    trace_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    parent_trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    original_trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(255), index=True)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    actor: Mapped[str] = mapped_column(
        String(255), nullable=False, default="SYSTEM", server_default="SYSTEM"
    )
    metadata_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
        server_default=text("now()"),
        index=True,
    )


class ReplayLedgerRecord(Base):
    """Idempotent, reason-audited surgical replay ledger enforcing unique idempotency keys."""

    __tablename__ = "replay_ledger"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), nullable=False, unique=True)
    target_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    target_stage: Mapped[str] = mapped_column(String(64), nullable=False)
    trace_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    parent_trace_id: Mapped[str] = mapped_column(String(128), nullable=False)
    original_trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(255), index=True)
    actor: Mapped[str] = mapped_column(String(256), nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_override: Mapped[JsonDict | None] = mapped_column(JSONB)
    affected_records: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    error_message: Mapped[str | None] = mapped_column(Text)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
        server_default=text("now()"),
        index=True,
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class RawEventAuditRecord(Base):
    """Inbound transactional raw request/response audit table (small payloads inline in JSONB)."""

    __tablename__ = "raw_event_audit"
    __table_args__ = (
        CheckConstraint(
            "status IN ('RECEIVED', 'NORMALIZED', 'QUARANTINED', 'FAILED')",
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
        default=_utc_now,
        server_default=text("now()"),
        index=True,
    )
    processed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class GlobalEntityMapRecord(Base):
    """Global Entity Map (GEM) crosswalk table mapping canonical entities to N external systems."""

    __tablename__ = "global_entity_map"
    __table_args__ = (
        CheckConstraint(
            "entity_type IN ('METER_ASSET', 'SERVICE_POINT', 'PREMISE', 'SERVICE_ORDER', 'WORK_ORDER', 'OUTAGE')",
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
        DateTime(timezone=True), nullable=False, default=_utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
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
        default=_utc_now,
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
        default=_utc_now,
        server_default=text("now()"),
    )


class ConnectionRecord(Base):
    """Operator-configured utility endpoint connection (secret_ref only, zero plaintext)."""

    __tablename__ = "connections"
    __table_args__ = (
        CheckConstraint(
            "category IN ('HES', 'MDM', 'ERP', 'OMS', 'GENERIC')",
            name="ck_connections_category",
        ),
        CheckConstraint(
            "protocol IN ('REST', 'SOAP', 'SFTP', 'WEBHOOK')",
            name="ck_connections_protocol",
        ),
        CheckConstraint(
            "auth_type IN ('NONE', 'MTLS', 'OAUTH2_CC', 'API_KEY', 'HMAC')",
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
        DateTime(timezone=True), nullable=False, default=_utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, server_default=text("now()")
    )


class ConnectionEntityRecord(Base):
    """Discovered and selected entity sync configuration bound to a ConnectionRecord."""

    __tablename__ = "connection_entities"
    __table_args__ = (
        CheckConstraint(
            "canonical_entity_type IN ('METER_ASSET', 'SERVICE_ORDER', 'WORK_ORDER', 'INTERVAL_READINGS')",
            name="ck_connection_entities_canonical_type",
        ),
        CheckConstraint(
            "sync_mode IN ('MANUAL', 'SCHEDULED', 'WEBHOOK')",
            name="ck_connection_entities_sync_mode",
        ),
        CheckConstraint(
            "(sync_mode = 'SCHEDULED' AND schedule_interval IS NOT NULL) OR sync_mode <> 'SCHEDULED'",
            name="ck_connection_entities_schedule_interval",
        ),
        CheckConstraint(
            "(sync_mode = 'WEBHOOK' AND webhook_secret_ref IS NOT NULL) OR sync_mode <> 'WEBHOOK'",
            name="ck_connection_entities_webhook_secret",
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
    schedule_interval: Mapped[str | None] = mapped_column(String(64))
    temporal_schedule_id: Mapped[str | None] = mapped_column(String(256))
    webhook_secret_ref: Mapped[str | None] = mapped_column(String(256))
    schema_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    checkpoint_cursor: Mapped[str | None] = mapped_column(String(512))
    total_records_synced: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    last_synced_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, server_default=text("now()")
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
            "status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED')",
            name="ck_sync_runs_status",
        ),
        CheckConstraint(
            "(status IN ('COMPLETED', 'FAILED') AND completed_at_utc IS NOT NULL) "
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
        default=_utc_now,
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
        default=_utc_now,
        server_default=text("now()"),
    )
