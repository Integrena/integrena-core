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

import audit.models  # noqa: F401  # Registers raw_event_audit on Base.metadata for Energy FKs
import connections.models  # noqa: F401  # Registers connections on Base.metadata for Energy FKs
import delivery_ledger.models  # noqa: F401  # Registers delivery_ledger on Base.metadata for Energy FKs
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
