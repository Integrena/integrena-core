"""SQLAlchemy ORM tables for Energy SCD-2 MeterAssets, CIM master data, and HES bindings."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

import audit.models  # noqa: F401  # Registers raw_event_audit on Base.metadata for Energy FKs
import connections.models  # noqa: F401  # Registers connections on Base.metadata for Energy FKs
import delivery_ledger.models  # noqa: F401  # Registers delivery_ledger on Base.metadata for Energy FKs
from database.base import Base, utc_now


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
        Index(
            "ix_meter_assets_updated_sort",
            text("effective_from_utc DESC"),
            "meter_serial",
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
        CheckConstraint(
            "protocol IN ('REST', 'SOAP', 'SFTP', 'KAFKA')",
            name="ck_meter_hes_bindings_protocol",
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


__all__ = [
    "ConsumerRecord",
    "MeterAssetRecord",
    "MeterHesBindingRecord",
    "PremiseRecord",
    "ServicePointRecord",
]
