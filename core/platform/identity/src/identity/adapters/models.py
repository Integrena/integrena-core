"""SQLAlchemy Control Plane ORM models for identity directory tables."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import JSON

from identity.domain import UserAccountStatus


def _utc_now() -> datetime:
    return datetime.now(UTC)


_JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class IdentityControlBase(DeclarativeBase):
    """Isolated SQLAlchemy metadata root for Control Plane identity tables."""


class ControlUserRecord(IdentityControlBase):
    """Canonical Control Plane user identity row."""

    __tablename__ = "control_users"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    email: Mapped[str] = mapped_column(String(320), nullable=False)
    display_name: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=UserAccountStatus.ACTIVE.value,
        server_default=UserAccountStatus.ACTIVE.value,
    )
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )

    __table_args__ = (UniqueConstraint("email", name="uq_control_users_email"),)


class ControlExternalIdentityRecord(IdentityControlBase):
    """External ``(idp_issuer, idp_subject) -> user_id`` link row."""

    __tablename__ = "control_external_identities"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("control_users.id", ondelete="CASCADE"),
        nullable=False,
    )
    idp_issuer: Mapped[str] = mapped_column(String(512), nullable=False)
    idp_subject: Mapped[str] = mapped_column(String(255), nullable=False)
    idp_realm_name: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)

    __table_args__ = (
        UniqueConstraint(
            "idp_issuer",
            "idp_subject",
            name="uq_control_external_identities_issuer_subject",
        ),
    )


class ControlEmailDomainRouteRecord(IdentityControlBase):
    """Verified DNS domain routing configuration for Home Realm Discovery."""

    __tablename__ = "control_email_domain_routes"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    domain: Mapped[str] = mapped_column(String(255), nullable=False)
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False)
    idp_issuer: Mapped[str] = mapped_column(String(512), nullable=False)
    idp_realm_name: Mapped[str] = mapped_column(String(128), nullable=False)
    sso_enforced: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    verified_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)

    __table_args__ = (UniqueConstraint("domain", name="uq_control_email_domain_routes_domain"),)


class ControlTrustedIssuerRecord(IdentityControlBase):
    """Trusted OIDC issuer row aligned directly with ``TrustedIssuerConfig`` / ``TrustedIssuerDTO``."""

    __tablename__ = "control_trusted_issuers"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    issuer_url: Mapped[str] = mapped_column(String(512), nullable=False)
    jwks_uri: Mapped[str | None] = mapped_column(Text, nullable=True)
    allowed_audiences: Mapped[list[str]] = mapped_column(_JSON_VARIANT, nullable=False)
    allowed_azp: Mapped[list[str]] = mapped_column(_JSON_VARIANT, nullable=False)
    host_header_override: Mapped[str | None] = mapped_column(String(255), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=_utc_now,
        onupdate=_utc_now,
    )

    __table_args__ = (UniqueConstraint("issuer_url", name="uq_control_trusted_issuers_url"),)


class ControlIdentityOutboxRecord(IdentityControlBase):
    """Durable Control Plane outbox row for identity aggregate domain events."""

    __tablename__ = "control_identity_outbox_events"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(128), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    occurred_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)


__all__ = [
    "ControlEmailDomainRouteRecord",
    "ControlExternalIdentityRecord",
    "ControlIdentityOutboxRecord",
    "ControlTrustedIssuerRecord",
    "ControlUserRecord",
    "IdentityControlBase",
]
