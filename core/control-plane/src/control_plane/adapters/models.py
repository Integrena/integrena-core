"""SQLAlchemy Control Plane ORM models for commercial SaaS tenants, apps, subscriptions, and cutover plans."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from control_plane.domain import (
    PlanTier,
    PromotionState,
    SubscriptionStatus,
    TenantLifecycleStatus,
)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class ControlPlaneSaasBase(DeclarativeBase):
    """Isolated SQLAlchemy metadata root for SaaS Control Plane management tables."""


class ControlAppRecord(ControlPlaneSaasBase):
    """Registered SaaS application product row."""

    __tablename__ = "control_apps"

    app_slug: Mapped[str] = mapped_column(String(64), primary_key=True)
    display_name: Mapped[str] = mapped_column(String(255), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    dedicated_only: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class ControlSaasTenantRecord(ControlPlaneSaasBase):
    """Commercial tenant account row managed by Control Plane sagas."""

    __tablename__ = "control_saas_tenants"

    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(64), nullable=False)
    plan_tier: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=PlanTier.FREE.value,
        server_default=PlanTier.FREE.value,
    )
    root_org_unit_id: Mapped[str] = mapped_column(String(128), nullable=False)
    lifecycle_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=TenantLifecycleStatus.ACTIVE.value,
        server_default=TenantLifecycleStatus.ACTIVE.value,
    )
    idp_issuer: Mapped[str | None] = mapped_column(String(512), nullable=True)
    idp_realm_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )

    __table_args__ = (UniqueConstraint("slug", name="uq_control_saas_tenants_slug"),)


class ControlAppSubscriptionRecord(ControlPlaneSaasBase):
    """Per-tenant SaaS application subscription + assigned Data Plane shard."""

    __tablename__ = "control_app_subscriptions"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("control_saas_tenants.tenant_id", ondelete="CASCADE"),
        nullable=False,
    )
    app_slug: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("control_apps.app_slug", ondelete="RESTRICT"),
        nullable=False,
    )
    plan_tier: Mapped[str] = mapped_column(String(32), nullable=False)
    shard_id: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=SubscriptionStatus.ACTIVE.value,
        server_default=SubscriptionStatus.ACTIVE.value,
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )

    __table_args__ = (
        UniqueConstraint("tenant_id", "app_slug", name="uq_control_app_subscriptions_tenant_app"),
    )


class ControlTenantMembershipRecord(ControlPlaneSaasBase):
    """Tenant-scoped membership linking Control Plane identity users to SaaS tenants."""

    __tablename__ = "control_tenant_memberships"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("control_saas_tenants.tenant_id", ondelete="CASCADE"),
        nullable=False,
    )
    user_id: Mapped[str] = mapped_column(String(128), nullable=False)
    role_code: Mapped[str] = mapped_column(String(128), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )

    __table_args__ = (
        UniqueConstraint("tenant_id", "user_id", name="uq_control_tenant_memberships_tenant_user"),
    )


class ControlIdempotencyKeyRecord(ControlPlaneSaasBase):
    """Durable HTTP/Saga idempotency record with strict payload hash binding."""

    __tablename__ = "control_idempotency_keys"

    scope_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    operation: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(255), primary_key=True)
    request_payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    response_json: Mapped[str] = mapped_column(Text, nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)


class ControlCellPromotionRecord(ControlPlaneSaasBase):
    """Dedicated Cell promotion export state and TTL cutover safety fence."""

    __tablename__ = "control_cell_promotions"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("control_saas_tenants.tenant_id", ondelete="CASCADE"),
        nullable=False,
    )
    target_cell_name: Mapped[str] = mapped_column(String(128), nullable=False)
    state: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=PromotionState.EXPORT_READY.value,
        server_default=PromotionState.EXPORT_READY.value,
    )
    cutover_earliest_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )


__all__ = [
    "ControlAppRecord",
    "ControlAppSubscriptionRecord",
    "ControlCellPromotionRecord",
    "ControlIdempotencyKeyRecord",
    "ControlPlaneSaasBase",
    "ControlSaasTenantRecord",
    "ControlTenantMembershipRecord",
]
