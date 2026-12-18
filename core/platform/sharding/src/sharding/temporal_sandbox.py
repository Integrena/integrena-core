"""100% pure Temporal sandbox workflow interceptor forwarding tenant headers deterministically.

This module intentionally imports ONLY stdlib + Temporal SDK workflow types (zero SQLAlchemy,
zero Alembic, zero network/storage I/O) so ``temporal.runtime`` can safely add ONLY
``"sharding.temporal_sandbox"`` to ``passthrough_modules`` inside the deterministic sandbox.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final, NoReturn

from temporalio.api.common.v1 import Payload
from temporalio.worker import (
    ContinueAsNewInput,
    ExecuteWorkflowInput,
    HandleQueryInput,
    HandleSignalInput,
    HandleUpdateInput,
    Interceptor,
    SignalChildWorkflowInput,
    SignalExternalWorkflowInput,
    StartActivityInput,
    StartChildWorkflowInput,
    StartLocalActivityInput,
    WorkflowInboundInterceptor,
    WorkflowInterceptorClassInput,
    WorkflowOutboundInterceptor,
)
from temporalio.workflow import ActivityHandle, ChildWorkflowHandle

TEMPORAL_TENANT_HEADER: Final[str] = "x-integrena-tenant-id"


def _merge_tenant_header(
    existing: Mapping[str, Payload],
    tenant_payload: Payload | None,
) -> Mapping[str, Payload]:
    if tenant_payload is None or TEMPORAL_TENANT_HEADER in existing:
        return existing
    merged = dict(existing)
    merged[TEMPORAL_TENANT_HEADER] = tenant_payload
    return merged


class _TenantWorkflowOutboundInterceptor(WorkflowOutboundInterceptor):
    def __init__(
        self,
        next_interceptor: WorkflowOutboundInterceptor,
        inbound: _TenantWorkflowInboundInterceptor,
    ) -> None:
        super().__init__(next_interceptor)
        self._inbound = inbound

    def _with_header(self, headers: Mapping[str, Payload]) -> Mapping[str, Payload]:
        return _merge_tenant_header(headers, self._inbound.tenant_payload)

    def start_activity(self, input: StartActivityInput) -> ActivityHandle[object]:
        input.headers = self._with_header(input.headers)
        return self.next.start_activity(input)

    def start_local_activity(self, input: StartLocalActivityInput) -> ActivityHandle[object]:
        input.headers = self._with_header(input.headers)
        return self.next.start_local_activity(input)

    async def start_child_workflow(
        self, input: StartChildWorkflowInput
    ) -> ChildWorkflowHandle[object, object]:
        input.headers = self._with_header(input.headers)
        return await self.next.start_child_workflow(input)

    def continue_as_new(self, input: ContinueAsNewInput) -> NoReturn:
        input.headers = self._with_header(input.headers)
        self.next.continue_as_new(input)

    async def signal_child_workflow(self, input: SignalChildWorkflowInput) -> None:
        input.headers = self._with_header(input.headers)
        await self.next.signal_child_workflow(input)

    async def signal_external_workflow(self, input: SignalExternalWorkflowInput) -> None:
        input.headers = self._with_header(input.headers)
        await self.next.signal_external_workflow(input)


class _TenantWorkflowInboundInterceptor(WorkflowInboundInterceptor):
    def __init__(self, next_interceptor: WorkflowInboundInterceptor) -> None:
        super().__init__(next_interceptor)
        self.tenant_payload: Payload | None = None

    def init(self, outbound: WorkflowOutboundInterceptor) -> None:
        self.next.init(_TenantWorkflowOutboundInterceptor(outbound, self))

    def _capture_header(self, headers: Mapping[str, Payload]) -> None:
        payload = headers.get(TEMPORAL_TENANT_HEADER)
        if payload is not None:
            self.tenant_payload = payload

    async def execute_workflow(self, input: ExecuteWorkflowInput) -> object:
        self._capture_header(input.headers)
        return await self.next.execute_workflow(input)

    async def handle_signal(self, input: HandleSignalInput) -> None:
        self._capture_header(input.headers)
        await self.next.handle_signal(input)

    async def handle_query(self, input: HandleQueryInput) -> object:
        self._capture_header(input.headers)
        return await self.next.handle_query(input)

    def handle_update_validator(self, input: HandleUpdateInput) -> None:
        self._capture_header(input.headers)
        self.next.handle_update_validator(input)

    async def handle_update_handler(self, input: HandleUpdateInput) -> object:
        self._capture_header(input.headers)
        return await self.next.handle_update_handler(input)


class TenantContextWorkflowInterceptor(Interceptor):
    """Temporal Worker Interceptor forwarding tenant context inside the deterministic sandbox."""

    def workflow_interceptor_class(
        self, input: WorkflowInterceptorClassInput
    ) -> type[WorkflowInboundInterceptor] | None:
        _ = input
        return _TenantWorkflowInboundInterceptor
