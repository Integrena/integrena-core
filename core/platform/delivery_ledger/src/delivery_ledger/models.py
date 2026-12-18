"""SQLAlchemy 2.0 ORM model for delivery_ledger."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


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
            "btrim(source_ref_type) <> ''",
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
        Index(
            "ix_delivery_ledger_request_payload_gin",
            "request_payload_json",
            postgresql_using="gin",
            postgresql_ops={"request_payload_json": "jsonb_path_ops"},
            postgresql_where=text("request_payload_json IS NOT NULL"),
        ),
        UniqueConstraint("idempotency_key", name="uq_delivery_ledger_idempotency_key"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), nullable=False)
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
