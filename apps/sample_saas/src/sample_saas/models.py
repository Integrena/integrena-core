"""Tenancy-free SQLAlchemy ORM model for ``sample_workspace_items`` (zero tenant_id column)."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import DateTime, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base


def _utc_now() -> datetime:
    return datetime.now(UTC)


class SampleWorkspaceItemRecord(Base):
    """Reference app ORM table relying on PostgreSQL 16 overlay RLS under MULTI_TENANT mode."""

    __tablename__ = "sample_workspace_items"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    slug: Mapped[str] = mapped_column(String(64), nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_utc_now)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utc_now, onupdate=_utc_now
    )

    __table_args__ = (UniqueConstraint("slug", name="uq_sample_workspace_items_slug"),)


def register_tables() -> None:
    """Explicit table registration hook invoked by runtime migrator/schema validators."""
    _ = SampleWorkspaceItemRecord.__table__


__all__ = ["SampleWorkspaceItemRecord", "register_tables"]
