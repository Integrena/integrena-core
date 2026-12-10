"""SQLAlchemy 2.0 ORM model for the immutable distributed trace_events ledger."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import DateTime, String, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


class TraceEventRecord(Base):
    """Immutable distributed business trace ledger table for <2s support lineage."""

    __tablename__ = "trace_events"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    trace_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    parent_trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    original_trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(255), index=True)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    actor: Mapped[str] = mapped_column(
        String(255), nullable=False, default="SYSTEM", server_default="SYSTEM"
    )
    metadata_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )
