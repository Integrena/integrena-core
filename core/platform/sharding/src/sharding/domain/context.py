"""Fail-closed TenantContext, identifier validation, and asyncio ContextVar management."""

from __future__ import annotations

import contextlib
import re
from collections.abc import Iterator
from contextvars import ContextVar
from dataclasses import dataclass

from seedwork import AuthorizationError, DomainError, Result, ValidationError

_TENANT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_APP_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_ORG_UNIT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def validate_tenant_id(raw: str) -> Result[str, DomainError]:
    """Validate strict ASCII tenant identifier free of delimiters, colons, slashes, or quotes."""
    cleaned = raw.strip()
    if not cleaned or _TENANT_ID_RE.fullmatch(cleaned) is None:
        return Result.fail(
            ValidationError(
                code="INVALID_TENANT_ID",
                message=(
                    f"Invalid tenant_id '{raw}': expected 1-64 chars matching "
                    "^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$."
                ),
                remediation_hint="Use an alphanumeric tenant ID with '.', '_', or '-' only.",
            )
        )
    return Result.ok(cleaned)


def validate_app_slug(raw: str) -> Result[str, DomainError]:
    """Validate strict lowercase multi-tenant application slug."""
    cleaned = raw.strip().lower()
    if not cleaned or _APP_SLUG_RE.fullmatch(cleaned) is None:
        return Result.fail(
            ValidationError(
                code="INVALID_APP_SLUG",
                message=(
                    f"Invalid app_slug '{raw}': expected 1-64 lowercase chars matching "
                    "^[a-z0-9][a-z0-9_-]{0,63}$."
                ),
                remediation_hint="Configure a valid lowercase application slug (e.g. 'platform').",
            )
        )
    return Result.ok(cleaned)


@dataclass(frozen=True)
class TenantContext:
    """Verified, immutable tenant execution scope bound via ContextVar."""

    tenant_id: str
    app_slug: str = "platform"
    org_unit_id: str | None = None
    subject_key: str | None = None

    def __post_init__(self) -> None:
        tid_res = validate_tenant_id(self.tenant_id)
        if tid_res.is_err:
            raise ValueError(tid_res.unwrap_err().message)
        app_res = validate_app_slug(self.app_slug)
        if app_res.is_err:
            raise ValueError(app_res.unwrap_err().message)
        clean_org: str | None = None
        if self.org_unit_id is not None:
            cand = self.org_unit_id.strip()
            if not cand or _ORG_UNIT_RE.fullmatch(cand) is None:
                raise ValueError(f"Invalid TenantContext.org_unit_id '{self.org_unit_id}'.")
            clean_org = cand
        clean_subject: str | None = None
        if self.subject_key is not None:
            cand_sub = self.subject_key.strip()
            if not cand_sub:
                raise ValueError("TenantContext.subject_key must be non-empty when provided.")
            clean_subject = cand_sub
        object.__setattr__(self, "tenant_id", tid_res.unwrap())
        object.__setattr__(self, "app_slug", app_res.unwrap())
        object.__setattr__(self, "org_unit_id", clean_org)
        object.__setattr__(self, "subject_key", clean_subject)


_TENANT_CONTEXT_VAR: ContextVar[TenantContext | None] = ContextVar(
    "integrena_tenant_context",
    default=None,
)


def current_tenant_context() -> TenantContext | None:
    """Return active TenantContext or None if unbound."""
    return _TENANT_CONTEXT_VAR.get()


def require_tenant_context() -> Result[TenantContext, DomainError]:
    """Fail-closed lookup of the active TenantContext."""
    ctx = _TENANT_CONTEXT_VAR.get()
    if ctx is None:
        return Result.fail(
            AuthorizationError(
                code="MISSING_TENANT_CONTEXT",
                message="Operation requires an active multi-tenant execution context (fail-closed).",
                remediation_hint=(
                    "Bind TenantContext via authenticated request scope, Temporal interceptor, "
                    "stream partition, or explicit bound_tenant_context(...)."
                ),
            )
        )
    return Result.ok(ctx)


@contextlib.contextmanager
def bound_tenant_context(ctx: TenantContext) -> Iterator[TenantContext]:
    """Bind verified TenantContext for the current coroutine/task scope and reset safely."""
    token = _TENANT_CONTEXT_VAR.set(ctx)
    try:
        yield ctx
    finally:
        _TENANT_CONTEXT_VAR.reset(token)
