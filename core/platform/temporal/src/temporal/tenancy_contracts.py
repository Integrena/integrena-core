"""Pure-stdlib Temporal workflow tenancy port and canonical prefix helpers."""

from __future__ import annotations

from typing import Protocol

from seedwork import DomainError, Result

TEMPORAL_UNPREFIXED_SYSTEM_PREFIXES: tuple[str, ...] = (
    "stream-",
    "sync:",
    "cmd-",
    "cmd:",
    "replay:",
    "sched:",
    "ntf-",
)


def strip_tenant_workflow_prefix(workflow_id: str) -> str:
    """Strip an explicit `{tenant_id}:` multi-tenant prefix while preserving system prefixes."""
    clean = workflow_id.strip()
    if clean.startswith(TEMPORAL_UNPREFIXED_SYSTEM_PREFIXES):
        return clean
    if ":" in clean:
        _prefix, remainder = clean.split(":", 1)
        if remainder.strip():
            return remainder.strip()
    return clean


class WorkflowTenantScopePort(Protocol):
    """Port enforcing multi-tenant workflow/schedule prefixing, IDOR ownership, and visibility."""

    def format_workflow_id(self, raw_id: str) -> Result[str, DomainError]: ...

    def format_schedule_id(self, raw_id: str) -> Result[str, DomainError]: ...

    def strip_tenant_prefix(self, scoped_id: str) -> str: ...

    def assert_owned_id(self, scoped_id: str) -> Result[str, DomainError]: ...

    def scope_visibility_query(self, user_query: str = "") -> Result[str, DomainError]: ...
