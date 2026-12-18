"""SQLAlchemy ORM tables for Energy service orders, work orders, grid topology, and calendar."""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

import audit.models  # noqa: F401  # Registers raw_event_audit on Base.metadata for Energy FKs
import connections.models  # noqa: F401  # Registers connections on Base.metadata for Energy FKs
import delivery_ledger.models  # noqa: F401  # Registers delivery_ledger on Base.metadata for Energy FKs
from database.base import Base, utc_now
from seedwork import JsonDict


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


__all__ = [
    "GridTopologyRecord",
    "ServiceOrderRecord",
    "UtilityCalendarEventRecord",
    "WorkOrderRecord",
]
