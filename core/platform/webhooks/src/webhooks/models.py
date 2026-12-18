"""SQLAlchemy 2.0 ORM models for webhook_endpoints and webhook_event_routes."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

import connections.models  # noqa: F401  # Registers connections table for ForeignKey("connections.id")
from database.base import Base, utc_now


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
        UniqueConstraint("endpoint_slug", name="uq_webhook_endpoints_slug"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    endpoint_slug: Mapped[str] = mapped_column(String(64), nullable=False)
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
        UniqueConstraint(
            "endpoint_id",
            "event_pattern",
            name="uq_webhook_routes_endpoint_pattern",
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
