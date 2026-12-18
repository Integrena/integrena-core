"""SQLAlchemy Control Plane ORM models for sharding topology and webhook ingress routing."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from sharding.domain.constants import (
    VIRTUAL_BUCKET_RING_SIZE,
    DatabaseShardStatus,
    ShardRoutingStrategy,
    TenantDirectoryStatus,
)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class ControlPlaneBase(DeclarativeBase):
    """Isolated SQLAlchemy metadata root for Global Control Plane topology tables."""


class ControlDatabaseShardRecord(ControlPlaneBase):
    """Physical PostgreSQL shard endpoint descriptor stored in Control Plane."""

    __tablename__ = "control_database_shards"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    writer_dsn: Mapped[str] = mapped_column(String(1024), nullable=False)
    reader_dsn: Mapped[str] = mapped_column(String(1024), nullable=False)
    routing_strategy: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=ShardRoutingStrategy.TENANT_REGISTRY.value,
        server_default=ShardRoutingStrategy.TENANT_REGISTRY.value,
    )
    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=DatabaseShardStatus.ACTIVE.value,
        server_default=DatabaseShardStatus.ACTIVE.value,
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )

    __table_args__ = (UniqueConstraint("name", name="uq_control_database_shards_name"),)


class ControlTenantRecord(ControlPlaneBase):
    """Canonical Control Plane tenant directory row across all routing strategies."""

    __tablename__ = "control_tenants"

    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    app_slug: Mapped[str] = mapped_column(String(64), primary_key=True)
    root_org_unit_id: Mapped[str] = mapped_column(String(128), nullable=False)
    shard_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("control_database_shards.id", ondelete="RESTRICT"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=TenantDirectoryStatus.ACTIVE.value,
        server_default=TenantDirectoryStatus.ACTIVE.value,
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )


class ControlTenantShardBindingRecord(ControlPlaneBase):
    """Explicit `(tenant_id, app_slug) -> shard_id` registry placement row."""

    __tablename__ = "control_tenant_shards"

    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    app_slug: Mapped[str] = mapped_column(String(64), primary_key=True)
    shard_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("control_database_shards.id", ondelete="CASCADE"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default=DatabaseShardStatus.ACTIVE.value,
        server_default=DatabaseShardStatus.ACTIVE.value,
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )


class ControlVirtualBucketAssignmentRecord(ControlPlaneBase):
    """Contiguous `[bucket_start, bucket_end]` ring assignment mapped to a shard."""

    __tablename__ = "control_virtual_buckets"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    app_slug: Mapped[str] = mapped_column(String(64), nullable=False)
    bucket_start: Mapped[int] = mapped_column(Integer, nullable=False)
    bucket_end: Mapped[int] = mapped_column(Integer, nullable=False)
    shard_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("control_database_shards.id", ondelete="CASCADE"),
        nullable=False,
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )

    __table_args__ = (
        UniqueConstraint("app_slug", "bucket_start", name="uq_control_virtual_buckets_app_start"),
        CheckConstraint(
            f"bucket_start >= 0 AND bucket_end >= bucket_start AND bucket_end < {VIRTUAL_BUCKET_RING_SIZE}",
            name="ck_control_virtual_buckets_bounds",
        ),
    )


class ControlWebhookIngressDirectoryRecord(ControlPlaneBase):
    """Globally unique public `/api/v1/ingress/{endpoint_slug}` -> tenant routing directory."""

    __tablename__ = "control_webhook_ingress_directory"

    endpoint_slug: Mapped[str] = mapped_column(String(128), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    app_slug: Mapped[str] = mapped_column(String(64), nullable=False)
    is_active: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default="true",
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )
