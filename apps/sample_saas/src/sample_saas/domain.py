"""Pure tenancy-free domain model for the reference ``sample_saas`` application."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

from seedwork import (
    DomainError,
    Result,
    ValidationError,
    generate_id,
    normalize_optional_utc,
)

WORKSPACE_ITEM_ID_PREFIX = "wki"
_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")


@dataclass(frozen=True)
class WorkspaceItem:
    """Tenancy-free SaaS workspace item (isolation is handled externally by Data Plane RLS)."""

    id: str
    slug: str
    title: str
    created_at_utc: datetime
    updated_at_utc: datetime

    @classmethod
    def create(
        cls,
        *,
        slug: str,
        title: str,
        now_utc: datetime,
    ) -> Result[WorkspaceItem, DomainError]:
        clean_slug = slug.strip().lower()
        clean_title = title.strip()
        if not clean_slug or _SLUG_RE.fullmatch(clean_slug) is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_ITEM_SLUG",
                    message="slug must match ^[a-z0-9][a-z0-9-]{0,62}$.",
                )
            )
        if not clean_title:
            return Result.fail(
                ValidationError(code="INVALID_ITEM_TITLE", message="title is required.")
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err or ts_res.unwrap() is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP", message="Aware UTC timestamp is required for now_utc."
                )
            )
        ts = ts_res.unwrap()
        return Result.ok(
            cls(
                id=generate_id(WORKSPACE_ITEM_ID_PREFIX),
                slug=clean_slug,
                title=clean_title,
                created_at_utc=ts,
                updated_at_utc=ts,
            )
        )


__all__ = ["WORKSPACE_ITEM_ID_PREFIX", "WorkspaceItem"]
