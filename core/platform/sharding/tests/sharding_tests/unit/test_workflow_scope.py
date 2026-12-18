"""Unit tests for PrefixTenantWorkflowScope and http_api prefix stripping."""

from __future__ import annotations

import pytest

from http_api import extract_workflow_correlation_id, strip_tenant_workflow_prefix
from sharding.application.workflow_scope import PrefixTenantWorkflowScope
from sharding.domain.context import TenantContext, bound_tenant_context


@pytest.mark.unit
def test_prefix_tenant_workflow_scope_requires_active_tenant_context() -> None:
    scope = PrefixTenantWorkflowScope()
    assert scope.format_workflow_id("sync:conn_1").is_err
    assert scope.assert_owned_id("t-1:sync:conn_1").is_err
    assert scope.scope_visibility_query("").is_err


@pytest.mark.unit
def test_prefix_tenant_workflow_scope_enforces_idempotent_prefix() -> None:
    scope = PrefixTenantWorkflowScope()
    with bound_tenant_context(TenantContext(tenant_id="acme", app_slug="platform")):
        assert scope.format_workflow_id("sync:conn_1").unwrap() == "acme:sync:conn_1"
        assert scope.format_workflow_id("sched:c1:e1").unwrap() == "acme:sched:c1:e1"
        assert scope.format_workflow_id("acme:sync:conn_1").unwrap() == "acme:sync:conn_1"
        assert scope.format_schedule_id("sched-1").unwrap() == "acme:sched-1"


@pytest.mark.unit
def test_prefix_tenant_workflow_scope_blocks_cross_tenant_idor() -> None:
    scope = PrefixTenantWorkflowScope()
    with bound_tenant_context(TenantContext(tenant_id="acme", app_slug="platform")):
        cross = scope.format_workflow_id("other:sync:conn_1")
        assert cross.is_err
        assert cross.unwrap_err().code == "CROSS_TENANT_WORKFLOW_ACCESS_DENIED"

        assert scope.assert_owned_id("acme:sync:conn_1").is_ok
        assert scope.assert_owned_id("other:sync:conn_1").is_err
        assert scope.assert_owned_id("sync:conn_1").is_err


@pytest.mark.unit
def test_prefix_tenant_workflow_scope_scopes_visibility_queries() -> None:
    scope = PrefixTenantWorkflowScope()
    with bound_tenant_context(TenantContext(tenant_id="acme", app_slug="platform")):
        assert scope.scope_visibility_query("").unwrap() == 'TenantId = "acme"'
        scoped = scope.scope_visibility_query('ExecutionStatus = "Running"').unwrap()
        assert scoped == '(TenantId = "acme") AND (ExecutionStatus = "Running")'


@pytest.mark.unit
def test_strip_tenant_prefix_preserves_canonical_correlation_prefixes() -> None:
    scope = PrefixTenantWorkflowScope()
    assert scope.strip_tenant_prefix("acme:sync:conn_1") == "sync:conn_1"
    assert scope.strip_tenant_prefix("sync:conn_1") == "sync:conn_1"
    assert scope.strip_tenant_prefix("ntf-abc123") == "ntf-abc123"
    assert strip_tenant_workflow_prefix("acme:stream-telemetry-abc") == "stream-telemetry-abc"
    assert extract_workflow_correlation_id("acme:sync:meter:conn_123:run_456") == "run_456"
