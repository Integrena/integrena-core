"""Shared repository validation helpers (aware UTC checks, string normalization)."""

from __future__ import annotations

from datetime import datetime

from canonical import DomainError


def validate_aware_utc(ts: datetime, *, field_name: str) -> DomainError | None:
    """Return NAIVE_TIMESTAMP DomainError if ``ts`` lacks explicit timezone info."""
    if ts.tzinfo is None or ts.utcoffset() is None:
        return DomainError(
            code="NAIVE_TIMESTAMP",
            message=f"{field_name} must be timezone-aware UTC.",
            remediation_hint="Pass an explicit timezone-aware UTC datetime.",
        )
    return None
