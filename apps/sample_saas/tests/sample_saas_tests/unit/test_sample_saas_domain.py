"""Unit tests for tenancy-free ``sample_saas`` domain aggregate and ORM metadata."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from database.base import Base
from sample_saas.domain import WorkspaceItem
from sample_saas.models import SampleWorkspaceItemRecord, register_tables


@pytest.mark.unit
def test_sample_saas_domain_validation_requires_aware_utc_clock() -> None:
    now = datetime(2026, 12, 18, 18, 0, tzinfo=UTC)
    assert WorkspaceItem.create(slug="Bad Slug!", title="Ok", now_utc=now).is_err
    assert WorkspaceItem.create(slug="good-slug", title="  ", now_utc=now).is_err
    assert WorkspaceItem.create(
        slug="good-slug", title="Ok", now_utc=datetime(2026, 12, 18, 18, 0)
    ).is_err

    item = WorkspaceItem.create(slug="Alpha-1", title="Alpha Workspace", now_utc=now).unwrap()
    assert item.id.startswith("wki_")
    assert item.slug == "alpha-1"
    assert item.created_at_utc == now

    register_tables()
    cols = {c.name for c in SampleWorkspaceItemRecord.__table__.columns}
    assert "tenant_id" not in cols
    assert {"id", "slug", "title", "created_at_utc", "updated_at_utc"} == cols
    assert "sample_workspace_items" in Base.metadata.tables
