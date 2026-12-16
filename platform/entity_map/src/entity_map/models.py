"""SQLAlchemy 2.0 ORM model for global_entity_map."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Index, String, text
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now


class GlobalEntityMapRecord(Base):
    """Global Entity Map (GEM) crosswalk table mapping canonical entities to N external systems."""

    __tablename__ = "global_entity_map"
    __table_args__ = (
        CheckConstraint("btrim(entity_type) <> ''", name="ck_gem_entity_type"),
        Index(
            "uq_gem_external_lookup",
            "entity_type",
            "external_system",
            "external_id",
            unique=True,
        ),
        Index(
            "uq_gem_canonical_lookup",
            "entity_type",
            "canonical_id",
            "external_system",
            unique=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    external_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    external_id: Mapped[str] = mapped_column(String(256), nullable=False)
    last_synced_hash: Mapped[str | None] = mapped_column(String(64))
    last_synced_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )
