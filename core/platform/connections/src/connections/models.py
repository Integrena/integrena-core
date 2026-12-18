"""SQLAlchemy 2.0 ORM models for connections, connection_entities, sync_runs & OAuth2 tokens."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


class ConnectionRecord(Base):
    """Operator-configured external endpoint connection (secret_ref only, zero plaintext)."""

    __tablename__ = "connections"
    __table_args__ = (
        CheckConstraint("btrim(category) <> ''", name="ck_connections_category"),
        CheckConstraint(
            "protocol IN ('REST', 'SOAP', 'SFTP', 'WEBHOOK', 'KAFKA')",
            name="ck_connections_protocol",
        ),
        CheckConstraint(
            "auth_type IN ('NONE', 'BASIC', 'BEARER_TOKEN', 'MTLS', 'OAUTH2_CC', 'API_KEY', 'HMAC', 'SASL_PLAINTEXT', 'SASL_SSL')",
            name="ck_connections_auth_type",
        ),
        CheckConstraint(
            "status IN ('ACTIVE', 'DISABLED', 'ERROR')",
            name="ck_connections_status",
        ),
        CheckConstraint(
            "last_test_status IS NULL OR last_test_status IN ('HEALTHY', 'UNREACHABLE', 'CERT_ERROR')",
            name="ck_connections_test_status",
        ),
        UniqueConstraint("slug", name="uq_connections_slug"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    slug: Mapped[str] = mapped_column(String(64), nullable=False)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    category: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    vendor: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    protocol: Mapped[str] = mapped_column(String(32), nullable=False)
    endpoint_url: Mapped[str] = mapped_column(String(1024), nullable=False)
    auth_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="NONE", server_default="NONE"
    )
    secret_ref: Mapped[str | None] = mapped_column(String(256))
    mtls_cert_path: Mapped[str | None] = mapped_column(String(1024))
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ACTIVE", server_default="ACTIVE", index=True
    )
    public_config_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    last_tested_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_test_status: Mapped[str | None] = mapped_column(String(32))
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


class ConnectionEntityRecord(Base):
    """Discovered and selected entity sync configuration bound to a ConnectionRecord."""

    __tablename__ = "connection_entities"
    __table_args__ = (
        CheckConstraint(
            "btrim(canonical_entity_type) <> ''",
            name="ck_connection_entities_canonical_type",
        ),
        CheckConstraint(
            "sync_mode IN ('MANUAL', 'SCHEDULED', 'WEBHOOK')",
            name="ck_connection_entities_sync_mode",
        ),
        CheckConstraint(
            "sync_strategy IN ('INCREMENTAL', 'FULL_REFRESH')",
            name="ck_connection_entities_sync_strategy",
        ),
        CheckConstraint(
            "sync_from IN ('ALL', 'LAST_30D', 'LAST_7D', 'LAST_24H', 'CUSTOM')",
            name="ck_connection_entities_sync_from",
        ),
        CheckConstraint(
            "(sync_from = 'CUSTOM' AND sync_from_at_utc IS NOT NULL) OR sync_from <> 'CUSTOM'",
            name="ck_connection_entities_sync_from_at",
        ),
        CheckConstraint(
            "(sync_mode = 'SCHEDULED' AND schedule_interval IS NOT NULL) OR sync_mode <> 'SCHEDULED'",
            name="ck_connection_entities_schedule_interval",
        ),
        CheckConstraint(
            "total_records_synced >= 0",
            name="ck_connection_entities_total_synced",
        ),
        UniqueConstraint(
            "connection_id",
            "source_entity_name",
            name="uq_connection_entities_source",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    connection_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="CASCADE"), nullable=False, index=True
    )
    source_entity_name: Mapped[str] = mapped_column(String(128), nullable=False)
    canonical_entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    is_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    sync_mode: Mapped[str] = mapped_column(
        String(32), nullable=False, default="MANUAL", server_default="MANUAL"
    )
    sync_strategy: Mapped[str] = mapped_column(
        String(32), nullable=False, default="INCREMENTAL", server_default="INCREMENTAL"
    )
    sync_from: Mapped[str] = mapped_column(
        String(32), nullable=False, default="ALL", server_default="ALL"
    )
    sync_from_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    schedule_interval: Mapped[str | None] = mapped_column(String(64))
    temporal_schedule_id: Mapped[str | None] = mapped_column(String(256))
    schema_json: Mapped[JsonDict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    checkpoint_cursor: Mapped[str | None] = mapped_column(String(512))
    total_records_synced: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    last_synced_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


class SyncRunRecord(Base):
    """Durable connection entity sync workflow execution history row per connection entity."""

    __tablename__ = "sync_runs"
    __table_args__ = (
        CheckConstraint(
            "trigger_type IN ('MANUAL', 'SCHEDULED', 'WEBHOOK')",
            name="ck_sync_runs_trigger_type",
        ),
        CheckConstraint(
            "sync_strategy IN ('INCREMENTAL', 'FULL_REFRESH')",
            name="ck_sync_runs_sync_strategy",
        ),
        CheckConstraint(
            "status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'PARTIAL', 'FAILED', 'CANCELED')",
            name="ck_sync_runs_status",
        ),
        CheckConstraint(
            "(status IN ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELED') AND completed_at_utc IS NOT NULL) "
            "OR (status IN ('QUEUED', 'RUNNING') AND completed_at_utc IS NULL)",
            name="ck_sync_runs_completion",
        ),
        CheckConstraint(
            "records_fetched >= 0 AND records_synced >= 0 AND records_failed >= 0",
            name="ck_sync_runs_counts",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    connection_entity_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connection_entities.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    trigger_type: Mapped[str] = mapped_column(String(32), nullable=False)
    sync_strategy: Mapped[str] = mapped_column(
        String(32), nullable=False, default="INCREMENTAL", server_default="INCREMENTAL"
    )
    temporal_workflow_id: Mapped[str | None] = mapped_column(String(256), index=True)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    records_fetched: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    records_synced: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    records_failed: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    error_detail: Mapped[str | None] = mapped_column(Text)
    started_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ConnectionOAuthTokenRecord(Base):
    """Encrypted, row-locked OAuth2 access/refresh token cache scoped per ConnectionRecord."""

    __tablename__ = "connection_oauth_tokens"
    __table_args__ = (
        UniqueConstraint("connection_id", name="uq_connection_oauth_tokens_connection_id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    connection_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("connections.id", ondelete="CASCADE"),
        nullable=False,
    )
    access_token_ciphertext: Mapped[str] = mapped_column(Text, nullable=False)
    refresh_token_ciphertext: Mapped[str | None] = mapped_column(Text)
    token_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="Bearer", server_default="Bearer"
    )
    expires_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )
