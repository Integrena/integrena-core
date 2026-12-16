"""SQLAlchemy 2.0 ORM models for audit_log and raw_event_audit."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, CheckConstraint, DateTime, Index, Integer, String, Text, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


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
