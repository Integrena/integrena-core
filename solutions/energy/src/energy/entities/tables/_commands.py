"""SQLAlchemy ORM tables for Energy remote disconnect/reconnect batches and device commands."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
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
            "AND skipped_count >= 0 AND blocked_count >= 0 AND expired_count >= 0 "
            "AND cancelled_count >= 0",
            name="ck_device_cmd_batches_counts",
        ),
        CheckConstraint(
            "succeeded_count + failed_count + skipped_count + blocked_count "
            "+ expired_count + cancelled_count <= total_count",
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
    policy_key: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="credit_disconnect_default",
        server_default="credit_disconnect_default",
    )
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
    cancelled_count: Mapped[int] = mapped_column(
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


__all__ = [
    "DeviceCommandBatchRecord",
    "DeviceCommandRecord",
]
