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

from integrena_canonical import JsonDict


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
        Numeric(18, 6), nullable=False, default=Decimal("1")
    )
    register_digits: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    is_solar_bidirectional: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    effective_from_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    effective_to_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    is_current: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, index=True)
    external_ids: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False, default=dict)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=_utc_now,
        server_default=text("now()"),
        onupdate=_utc_now,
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
    raw_row_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    valid_row_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    quarantined_row_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    duplicate_row_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    received_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    normalized_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ExtractionJobRecord(Base):
    """Parent MDM multi-HES scatter-gather extraction job."""

    __tablename__ = "extraction_jobs"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    temporal_workflow_id: Mapped[str] = mapped_column(String(256), nullable=False, unique=True)
    requested_by_system: Mapped[str] = mapped_column(String(64), nullable=False)
    range_start_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    range_end_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    delivery_mode: Mapped[str] = mapped_column(String(32), nullable=False)
    total_slices: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    completed_slices: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_slices: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, server_default=text("now()")
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ExtractionSliceRecord(Base):
    """Per-HES extraction slice belonging to a parent ExtractionJob."""

    __tablename__ = "extraction_slices"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    job_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("extraction_jobs.id", ondelete="CASCADE"), nullable=False, index=True
    )
    hes_vendor: Mapped[str] = mapped_column(String(64), nullable=False)
    hes_endpoint_key: Mapped[str] = mapped_column(String(128), nullable=False)
    slice_start_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    slice_end_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    meter_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    batch_manifest_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("batch_manifests.id", ondelete="SET NULL"), index=True
    )
    last_error_code: Mapped[str | None] = mapped_column(String(64))
    last_error_detail: Mapped[str | None] = mapped_column(Text)
    dispatched_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DeliveryLedgerRecord(Base):
    """Two-phase idempotent outbound delivery receipt ledger."""

    __tablename__ = "delivery_ledger"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), nullable=False, unique=True)
    target_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    transport: Mapped[str] = mapped_column(String(32), nullable=False)
    source_ref_type: Mapped[str] = mapped_column(String(32), nullable=False)
    source_ref_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    http_status_code: Mapped[int | None] = mapped_column(Integer)
    external_ack_id: Mapped[str | None] = mapped_column(String(256), index=True)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    outbound_payload_uri: Mapped[str | None] = mapped_column(String(1024))
    record_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, server_default=text("now()")
    )
    delivered_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class OutageRecordOrm(Base):
    """Storm outage state table supporting feeder-grouped scheduled escalation sweeps."""

    __tablename__ = "outages"
    __table_args__ = (
        Index(
            "ix_outages_open_escalation_sweep",
            "detected_at_utc",
            postgresql_where=text("status = 'OPEN'"),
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
    detected_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    escalated_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    restored_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class AuditLogRecord(Base):
    """Immutable operator audit trail for replays, overrides, and administrative actions."""

    __tablename__ = "audit_log"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    actor_subject: Mapped[str] = mapped_column(String(256), nullable=False, index=True)
    action: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    metadata_json: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False, default=dict)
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
    actor: Mapped[str] = mapped_column(String(255), nullable=False, default="SYSTEM")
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
    affected_records: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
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
