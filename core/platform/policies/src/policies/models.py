"""SQLAlchemy 2.0 ORM model for the generic Platform Policy Registry table."""

from __future__ import annotations

from datetime import datetime
from typing import Final

from sqlalchemy import (
    Boolean,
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

_DEFAULT_POLICY_ACTOR: Final[str] = "SYSTEM"


class PolicyRecord(Base):
    """Industry-agnostic named policy persisted with validated JSONB configuration."""

    __tablename__ = "policies"
    __table_args__ = (
        CheckConstraint("btrim(policy_key) <> ''", name="ck_policies_key_non_blank"),
        CheckConstraint("btrim(name) <> ''", name="ck_policies_name_non_blank"),
        CheckConstraint("btrim(policy_type) <> ''", name="ck_policies_type_non_blank"),
        CheckConstraint("version >= 1", name="ck_policies_version_pos"),
        CheckConstraint(
            "jsonb_typeof(scope_json) = 'object'",
            name="ck_policies_scope_object",
        ),
        CheckConstraint(
            "jsonb_typeof(config_json) = 'object'",
            name="ck_policies_config_object",
        ),
        Index("ix_policies_type_active", "policy_type", "is_active"),
        UniqueConstraint("policy_key", name="uq_policies_policy_key"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    policy_key: Mapped[str] = mapped_column(String(64), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    policy_type: Mapped[str] = mapped_column(String(96), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    scope_json: Mapped[JsonDict] = mapped_column(
        JSONB,
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    config_json: Mapped[JsonDict] = mapped_column(
        JSONB,
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    updated_by: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        default=_DEFAULT_POLICY_ACTOR,
        server_default=_DEFAULT_POLICY_ACTOR,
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
