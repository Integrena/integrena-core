"""Unit tests for TenantContext validation and fail-closed ContextVar scoping."""

from __future__ import annotations

import pytest

from sharding.domain.context import (
    TenantContext,
    bound_tenant_context,
    current_tenant_context,
    require_tenant_context,
    validate_app_slug,
    validate_tenant_id,
)


@pytest.mark.unit
def test_tenant_context_normalizes_valid_identifiers() -> None:
    ctx = TenantContext(
        tenant_id="  acme-corp_01.prod  ",
        app_slug="  Platform_App  ",
        org_unit_id="  org_acme  ",
        subject_key="  sub-42  ",
    )
    assert ctx.tenant_id == "acme-corp_01.prod"
    assert ctx.app_slug == "platform_app"
    assert ctx.org_unit_id == "org_acme"
    assert ctx.subject_key == "sub-42"


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_tenant_id",
    ["", "   ", "bad:colon", "bad/slash", "bad space", ".leadingdot", "x" * 65],
)
def test_validate_tenant_id_rejects_malformed_values(bad_tenant_id: str) -> None:
    res = validate_tenant_id(bad_tenant_id)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_TENANT_ID"


@pytest.mark.unit
@pytest.mark.parametrize("bad_slug", ["", "   ", "Bad:Slug", "bad/slug", "-dash", "s" * 65])
def test_validate_app_slug_rejects_malformed_values(bad_slug: str) -> None:
    res = validate_app_slug(bad_slug)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_APP_SLUG"


@pytest.mark.unit
def test_require_tenant_context_fails_closed_when_unbound() -> None:
    assert current_tenant_context() is None
    res = require_tenant_context()
    assert res.is_err
    assert res.unwrap_err().code == "MISSING_TENANT_CONTEXT"


@pytest.mark.unit
def test_bound_tenant_context_restores_parent_on_exception() -> None:
    outer = TenantContext(tenant_id="t-outer", app_slug="platform")
    inner = TenantContext(tenant_id="t-inner", app_slug="platform")

    with bound_tenant_context(outer):
        assert require_tenant_context().unwrap() == outer
        with pytest.raises(RuntimeError, match="boom"), bound_tenant_context(inner):
            assert require_tenant_context().unwrap() == inner
            raise RuntimeError("boom")
        assert require_tenant_context().unwrap() == outer

    assert current_tenant_context() is None
