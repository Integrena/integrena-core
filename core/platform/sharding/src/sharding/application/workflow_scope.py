"""Tenant workflow/schedule prefixing, IDOR ownership, and visibility query scoping."""

from __future__ import annotations

from seedwork import AuthorizationError, DomainError, Result, ValidationError
from sharding.domain.constants import TEMPORAL_TENANT_SEARCH_ATTRIBUTE
from sharding.domain.context import require_tenant_context
from temporal.tenancy_contracts import (
    TEMPORAL_UNPREFIXED_SYSTEM_PREFIXES,
    WorkflowTenantScopePort,
    strip_tenant_workflow_prefix,
)


class PrefixTenantWorkflowScope(WorkflowTenantScopePort):
    """Fail-closed Temporal isolation helper enforcing ``{tenant_id}:`` prefixes and visibility filters."""

    def format_workflow_id(self, raw_id: str) -> Result[str, DomainError]:
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            return Result.fail(ctx_res.unwrap_err())
        tid = ctx_res.unwrap().tenant_id
        clean = raw_id.strip()
        if not clean:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORKFLOW_ID",
                    message="workflow_id must be non-empty.",
                    remediation_hint="Provide a valid base workflow ID.",
                )
            )
        prefix = f"{tid}:"
        if clean.startswith(prefix):
            return Result.ok(clean)
        if ":" in clean and not clean.startswith(TEMPORAL_UNPREFIXED_SYSTEM_PREFIXES):
            return Result.fail(
                AuthorizationError(
                    code="CROSS_TENANT_WORKFLOW_ACCESS_DENIED",
                    message=f"Workflow ID '{clean}' belongs to a different tenant.",
                    remediation_hint="Pass an unprefixed or matching tenant-prefixed workflow ID.",
                )
            )
        return Result.ok(f"{prefix}{clean}")

    def format_schedule_id(self, raw_id: str) -> Result[str, DomainError]:
        return self.format_workflow_id(raw_id)

    def strip_tenant_prefix(self, scoped_id: str) -> str:
        return strip_tenant_workflow_prefix(scoped_id)

    def assert_owned_id(self, scoped_id: str) -> Result[str, DomainError]:
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            return Result.fail(ctx_res.unwrap_err())
        tid = ctx_res.unwrap().tenant_id
        clean = scoped_id.strip()
        prefix = f"{tid}:"
        if not clean.startswith(prefix):
            return Result.fail(
                AuthorizationError(
                    code="CROSS_TENANT_WORKFLOW_ACCESS_DENIED",
                    message=(
                        f"Identifier '{clean}' is not owned by active tenant '{tid}' "
                        "(IDOR blocked)."
                    ),
                    remediation_hint="Target only workflow or schedule IDs prefixed with your tenant.",
                )
            )
        return Result.ok(clean)

    def scope_visibility_query(self, user_query: str = "") -> Result[str, DomainError]:
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            return Result.fail(ctx_res.unwrap_err())
        tid = ctx_res.unwrap().tenant_id
        tenant_clause = f'{TEMPORAL_TENANT_SEARCH_ATTRIBUTE} = "{tid}"'
        clean_user = user_query.strip()
        if not clean_user:
            return Result.ok(tenant_clause)
        return Result.ok(f"({tenant_clause}) AND ({clean_user})")
