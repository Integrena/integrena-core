"""SQLAlchemy ORM tables for Energy batch manifests, extraction jobs, and meter events."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

import audit.models  # noqa: F401  # Registers raw_event_audit on Base.metadata for Energy FKs
import connections.models  # noqa: F401  # Registers connections on Base.metadata for Energy FKs
import delivery_ledger.models  # noqa: F401  # Registers delivery_ledger on Base.metadata for Energy FKs
from database.base import Base, utc_now
from seedwork import JsonDict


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


class MeterEventRecord(Base):
    """Canonical IEC 61968-9 EndDeviceEvent table supporting two-phase lease escalation sweeps."""

    __tablename__ = "meter_events"
    __table_args__ = (
        CheckConstraint(
            "btrim(external_event_id) <> ''",
            name="ck_meter_events_external_id_non_blank",
        ),
        CheckConstraint(
            "btrim(meter_serial) <> ''",
            name="ck_meter_events_meter_serial_non_blank",
        ),
        CheckConstraint(
            "btrim(hes_vendor) <> ''",
            name="ck_meter_events_hes_vendor_non_blank",
        ),
        CheckConstraint(
            "event_type_code IS NULL OR btrim(event_type_code) <> ''",
            name="ck_meter_events_type_code_non_blank",
        ),
        CheckConstraint(
            "escalation_group_workflow_id IS NULL OR btrim(escalation_group_workflow_id) <> ''",
            name="ck_meter_events_workflow_id_non_blank",
        ),
        CheckConstraint(
            "event_category IN ('OUTAGE', 'TAMPER', 'POWER_QUALITY', 'HARDWARE', 'COMMUNICATION')",
            name="ck_meter_events_category",
        ),
        CheckConstraint(
            "status IN ('OPEN', 'ESCALATING', 'ESCALATED', 'RESOLVED')",
            name="ck_meter_events_status",
        ),
        CheckConstraint(
            "severity IN ('SINGLE_METER', 'TRANSFORMER', 'FEEDER')",
            name="ck_meter_events_severity",
        ),
        CheckConstraint(
            "details_json IS NULL OR jsonb_typeof(details_json) = 'object'",
            name="ck_meter_events_details_object",
        ),
        CheckConstraint(
            "(status = 'ESCALATING' AND escalation_group_workflow_id IS NOT NULL "
            "AND escalation_lease_expires_at_utc IS NOT NULL) "
            "OR (status <> 'ESCALATING' AND escalation_lease_expires_at_utc IS NULL)",
            name="ck_meter_events_lease",
        ),
        CheckConstraint(
            "(status = 'ESCALATED' AND escalation_group_workflow_id IS NOT NULL AND escalated_at_utc IS NOT NULL) "
            "OR (status = 'OPEN' AND escalation_group_workflow_id IS NULL AND escalated_at_utc IS NULL) "
            "OR (status = 'ESCALATING' AND escalated_at_utc IS NULL) "
            "OR (status = 'RESOLVED' AND ("
            "(escalation_group_workflow_id IS NULL AND escalated_at_utc IS NULL) "
            "OR (escalation_group_workflow_id IS NOT NULL AND escalated_at_utc IS NOT NULL)))",
            name="ck_meter_events_escalation",
        ),
        CheckConstraint(
            "(status = 'RESOLVED' AND resolved_at_utc IS NOT NULL) "
            "OR (status <> 'RESOLVED' AND resolved_at_utc IS NULL)",
            name="ck_meter_events_resolution",
        ),
        CheckConstraint(
            "escalated_at_utc IS NULL OR escalated_at_utc >= detected_at_utc",
            name="ck_meter_events_escalate_after_detect",
        ),
        CheckConstraint(
            "resolved_at_utc IS NULL OR resolved_at_utc >= detected_at_utc",
            name="ck_meter_events_resolve_after_detect",
        ),
        Index(
            "ix_meter_events_open_escalation_sweep",
            "event_category",
            "detected_at_utc",
            "id",
            postgresql_where=text("status IN ('OPEN', 'ESCALATING')"),
        ),
        Index(
            "ix_meter_events_open_sweep_all",
            "detected_at_utc",
            "id",
            postgresql_where=text("status IN ('OPEN', 'ESCALATING')"),
        ),
        Index(
            "ix_meter_events_escalating_lease",
            "escalation_lease_expires_at_utc",
            postgresql_where=text("status = 'ESCALATING'"),
        ),
        Index(
            "ix_meter_events_open_by_serial_cat",
            "meter_serial",
            "event_category",
            postgresql_where=text("status IN ('OPEN', 'ESCALATING', 'ESCALATED')"),
        ),
        Index(
            "ix_meter_events_detected_at_id",
            text("detected_at_utc DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_meter_events_category_detected_at",
            "event_category",
            text("detected_at_utc DESC"),
        ),
        Index(
            "ix_meter_events_category_escalated_at",
            "event_category",
            text("escalated_at_utc DESC"),
            postgresql_where=text("escalated_at_utc IS NOT NULL"),
        ),
        Index(
            "ix_meter_events_escalation_workflow_id",
            "escalation_group_workflow_id",
            postgresql_where=text("escalation_group_workflow_id IS NOT NULL"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    external_event_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    meter_serial: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    event_category: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    event_type_code: Mapped[str | None] = mapped_column(String(64))
    service_point_id: Mapped[str | None] = mapped_column(String(128), index=True)
    transformer_id: Mapped[str | None] = mapped_column(String(128), index=True)
    feeder_id: Mapped[str | None] = mapped_column(String(128), index=True)
    hes_vendor: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    details_json: Mapped[JsonDict | None] = mapped_column(JSONB(none_as_null=True))
    escalation_group_workflow_id: Mapped[str | None] = mapped_column(String(256))
    escalation_lease_expires_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    detected_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    escalated_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    resolved_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


__all__ = [
    "BatchManifestRecord",
    "ExtractionJobRecord",
    "ExtractionSliceRecord",
    "MeterEventRecord",
]
