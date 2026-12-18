"""Narrow integration tests for Temporal multi-tenant interceptors, sandbox & visibility."""

from __future__ import annotations

import pytest
from temporalio import activity
from temporalio.api.enums.v1 import IndexedValueType
from temporalio.api.operatorservice.v1 import AddSearchAttributesRequest
from temporalio.common import SearchAttributeKey
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner, SandboxRestrictions

from sharding.adapters.temporal_activity_interceptor import TenantContextActivityInterceptor
from sharding.adapters.temporal_client_interceptor import TenantContextClientInterceptor
from sharding.application.workflow_scope import PrefixTenantWorkflowScope
from sharding.domain.context import TenantContext, bound_tenant_context, require_tenant_context
from sharding.temporal_sandbox import TenantContextWorkflowInterceptor

from ._temporal_probe_workflows import (
    TenantChildWorkflow,
    TenantParentWorkflow,
    TenantProbeResult,
)

_PASSTHROUGH_SANDBOX_MODULES = (
    "sharding.temporal_sandbox",
    TenantParentWorkflow.__module__,
)


@activity.defn(name="sharding_test_read_tenant")
async def read_active_tenant_activity() -> str:
    return require_tenant_context().unwrap().tenant_id


@pytest.mark.narrow_integration
async def test_temporal_mt_interceptors_propagate_tenant_context() -> None:
    async with await WorkflowEnvironment.start_time_skipping(
        interceptors=[TenantContextClientInterceptor()],
    ) as env:
        await env.client.operator_service.add_search_attributes(
            AddSearchAttributesRequest(
                namespace=env.client.namespace,
                search_attributes={"TenantId": IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD},
            )
        )
        worker = Worker(
            env.client,
            task_queue="default",
            workflows=[TenantParentWorkflow, TenantChildWorkflow],
            activities=[read_active_tenant_activity],
            interceptors=[
                TenantContextWorkflowInterceptor(),
                TenantContextActivityInterceptor(app_slug="platform"),
            ],
            workflow_runner=SandboxedWorkflowRunner(
                restrictions=SandboxRestrictions.default.with_passthrough_modules(
                    *_PASSTHROUGH_SANDBOX_MODULES
                )
            ),
        )
        scope = PrefixTenantWorkflowScope()
        async with worker:
            with bound_tenant_context(TenantContext(tenant_id="acme", app_slug="platform")):
                wf_id = scope.format_workflow_id("sync:conn-1:run-1").unwrap()
                result = await env.client.execute_workflow(
                    TenantParentWorkflow.run,
                    id=wf_id,
                    task_queue="default",
                )
                assert result == TenantProbeResult(
                    parent_activity_tenant="acme",
                    child_activity_tenant="acme",
                )

                desc = await env.client.get_workflow_handle(wf_id).describe()
                sa_key = SearchAttributeKey.for_keyword("TenantId")
                assert desc.typed_search_attributes.get(sa_key) == "acme"

            with bound_tenant_context(TenantContext(tenant_id="rival", app_slug="platform")):
                assert scope.scope_visibility_query("").unwrap() == 'TenantId = "rival"'

                with pytest.raises(Exception, match="CROSS_TENANT_TEMPORAL_ACCESS_DENIED"):
                    await env.client.start_workflow(
                        TenantParentWorkflow.run,
                        id=wf_id,
                        task_queue="default",
                    )
