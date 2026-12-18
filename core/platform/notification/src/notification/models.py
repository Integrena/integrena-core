"""SQLAlchemy ORM models for the domain-agnostic platform Notification Engine."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    PrimaryKeyConstraint,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base
from seedwork import JsonDict

_CHANNEL_CHECK = "channel IN ('IN_APP','EMAIL','WEBHOOK','SLACK','TEAMS','PAGERDUTY','LOCAL_SINK')"
_SEVERITY_CHECK = "severity IN ('INFO','WARNING','HIGH','CRITICAL')"
_MIN_SEVERITY_CHECK = "min_severity IN ('INFO','WARNING','HIGH','CRITICAL')"
_CATEGORY_CHECK = "category IN ('OUTAGE','DATA_QUALITY','SYNC','REPLAY','SECURITY','SYSTEM')"
_DELIVERY_STATUS_CHECK = "status IN ('PENDING','DELIVERED','FAILED')"
_SECRET_BEARING_URL_CHECK = (
    "(channel NOT IN ('SLACK','TEAMS','PAGERDUTY')) "
    "OR (endpoint_url IS NULL AND secret_ref IS NOT NULL)"
)


class NotificationRouteRecord(Base):
    """Configurable alert routing rule mapping event_type + severity to a channel & audience."""

    __tablename__ = "notification_routes"
    __table_args__ = (
        PrimaryKeyConstraint("id", name="pk_notification_routes"),
        CheckConstraint(_CHANNEL_CHECK, name="ck_notification_routes_channel"),
        CheckConstraint(_MIN_SEVERITY_CHECK, name="ck_notification_routes_min_severity"),
        CheckConstraint(
            "cooldown_seconds >= 0 AND cooldown_seconds <= 86400",
            name="ck_notification_routes_cooldown_bounds",
        ),
        CheckConstraint(
            _SECRET_BEARING_URL_CHECK,
            name="ck_notification_routes_secret_bearing_channels",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    min_severity: Mapped[str] = mapped_column(String(16), nullable=False)
    target_audiences: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    endpoint_url: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    secret_ref: Mapped[str | None] = mapped_column(String(256), nullable=True)
    channel_config_json: Mapped[JsonDict] = mapped_column(
        JSONB,
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    cooldown_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, default=900, server_default=text("900")
    )
    non_suppressible: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true"), index=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NotificationTemplateRecord(Base):
    """Optional DB-managed Jinja2 subject/body template override per (event_type, channel)."""

    __tablename__ = "notification_templates"
    __table_args__ = (
        UniqueConstraint("event_type", "channel", name="uq_notification_templates_event_channel"),
        CheckConstraint(_CHANNEL_CHECK, name="ck_notification_templates_channel"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    subject_template: Mapped[str] = mapped_column(Text, nullable=False)
    body_template: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NotificationCooldownBucketRecord(Base):
    """Atomic PostgreSQL cooldown bucket preventing burst alert-fatigue race conditions."""

    __tablename__ = "notification_cooldown_buckets"
    __table_args__ = (
        Index("ix_notification_cooldown_buckets_updated_at", "updated_at"),
        CheckConstraint(
            "suppressed_count >= 0",
            name="ck_notification_cooldown_buckets_suppressed_non_negative",
        ),
        UniqueConstraint(
            "route_id",
            "dedup_key",
            "bucket_epoch",
            name="uq_notification_cooldown_buckets_key",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    route_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("notification_routes.id", ondelete="CASCADE"),
        nullable=False,
    )
    dedup_key: Mapped[str] = mapped_column(String(256), nullable=False)
    bucket_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_notification_id: Mapped[str] = mapped_column(String(64), nullable=False)
    suppressed_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NotificationRecordOrm(Base):
    """Immutable compiled notification alert powering In-App Inbox and external deliveries."""

    __tablename__ = "notification_records"
    __table_args__ = (
        Index("ix_notification_records_created_desc", text("created_at DESC")),
        Index(
            "ix_notification_records_audiences_gin",
            "target_audiences",
            postgresql_using="gin",
        ),
        CheckConstraint(_CATEGORY_CHECK, name="ck_notification_records_category"),
        CheckConstraint(_SEVERITY_CHECK, name="ck_notification_records_severity"),
        CheckConstraint(
            "suppressed_count >= 0",
            name="ck_notification_records_suppressed_non_negative",
        ),
        UniqueConstraint("idempotency_key", name="uq_notification_records_idempotency_key"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    category: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    severity: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    title: Mapped[str] = mapped_column(String(256), nullable=False)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    dedup_key: Mapped[str] = mapped_column(String(256), nullable=False, index=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    source_service: Mapped[str] = mapped_column(String(128), nullable=False)
    correlation_id: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    deep_link_path: Mapped[str | None] = mapped_column(String(512), nullable=True)
    payload_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    target_audiences: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    recipient_subject: Mapped[str | None] = mapped_column(String(256), nullable=True, index=True)
    suppressed_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    non_suppressible: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NotificationDeliveryRecord(Base):
    """Immutable per-channel delivery execution and compliance audit record."""

    __tablename__ = "notification_deliveries"
    __table_args__ = (
        Index("ix_notification_deliveries_status_created", "status", "created_at"),
        CheckConstraint(_CHANNEL_CHECK, name="ck_notification_deliveries_channel"),
        CheckConstraint(_DELIVERY_STATUS_CHECK, name="ck_notification_deliveries_status"),
        CheckConstraint(
            "attempt_count >= 0",
            name="ck_notification_deliveries_attempt_non_negative",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    notification_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("notification_records.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    route_id: Mapped[str | None] = mapped_column(
        String(64),
        ForeignKey("notification_routes.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    route_name: Mapped[str] = mapped_column(String(160), nullable=False)
    channel: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(512), nullable=True)
    external_message_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    rendered_title: Mapped[str | None] = mapped_column(String(256), nullable=True)
    rendered_body: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class NotificationInboxStateRecord(Base):
    """Per-user read/acknowledge/dismiss state for role-broadcast and targeted inbox alerts."""

    __tablename__ = "notification_inbox_states"
    __table_args__ = (
        UniqueConstraint(
            "notification_id",
            "user_subject",
            name="uq_notification_inbox_states_key",
        ),
    )

    id: Mapped[str] = mapped_column(
        String(64),
        primary_key=True,
        server_default=text("'nis_' || replace(gen_random_uuid()::text, '-', '')"),
    )
    notification_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("notification_records.id", ondelete="CASCADE"),
        nullable=False,
    )
    user_subject: Mapped[str] = mapped_column(String(256), nullable=False)
    read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    dismissed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class NotificationUserPreferenceRecord(Base):
    """Per-user notification channel opt-in/opt-out preferences."""

    __tablename__ = "notification_user_preferences"
    __table_args__ = (
        CheckConstraint(_CHANNEL_CHECK, name="ck_notification_user_prefs_channel"),
        UniqueConstraint(
            "user_subject",
            "event_type",
            "channel",
            name="uq_notification_user_prefs_key",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    user_subject: Mapped[str] = mapped_column(String(256), nullable=False)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
