"""Temporal Client & Activity Interceptors enforcing multi-tenant headers and search attributes."""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from dataclasses import replace

from temporalio.api.common.v1 import Payload
from temporalio.client import (
    BackfillScheduleInput,
    CancelWorkflowInput,
    CreateScheduleInput,
    DeleteScheduleInput,
    DescribeScheduleInput,
    DescribeWorkflowInput,
    FetchWorkflowHistoryEventsInput,
    OutboundInterceptor,
    PauseScheduleInput,
    QueryWorkflowInput,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleDescription,
    ScheduleHandle,
    ScheduleUpdate,
    ScheduleUpdateInput,
    SignalWorkflowInput,
    StartWorkflowInput,
    StartWorkflowUpdateInput,
    TerminateWorkflowInput,
    TriggerScheduleInput,
    UnpauseScheduleInput,
    UpdateScheduleInput,
    WorkflowExecutionDescription,
    WorkflowHandle,
    WorkflowHistoryEventAsyncIterator,
    WorkflowUpdateHandle,
)
from temporalio.client import (
    Interceptor as ClientInterceptor,
)
from temporalio.common import SearchAttributeKey, SearchAttributePair, TypedSearchAttributes
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError

from sharding.domain.constants import TEMPORAL_TENANT_HEADER, TEMPORAL_TENANT_SEARCH_ATTRIBUTE
from sharding.domain.context import require_tenant_context

_TENANT_ID_SA_KEY: SearchAttributeKey[str] = SearchAttributeKey.for_keyword(
    TEMPORAL_TENANT_SEARCH_ATTRIBUTE
)


def _encode_tenant_header(tenant_id: str) -> Payload:
    return DataConverter.default.payload_converter.to_payload(tenant_id)


def _inject_tenant_headers(
    existing: Mapping[str, Payload] | None,
    tenant_id: str,
) -> dict[str, Payload]:
    merged = dict(existing or {})
    merged[TEMPORAL_TENANT_HEADER] = _encode_tenant_header(tenant_id)
    return merged


def _assert_prefixed_id(identifier: str, *, tenant_id: str, kind: str) -> None:
    expected = f"{tenant_id}:"
    if not identifier.startswith(expected):
        raise ApplicationError(
            f"Multi-tenant Temporal {kind} ID '{identifier}' must begin with '{expected}'.",
            type="CROSS_TENANT_TEMPORAL_ACCESS_DENIED",
            non_retryable=True,
        )


def _require_active_tenant_id() -> str:
    ctx_res = require_tenant_context()
    if ctx_res.is_err:
        err = ctx_res.unwrap_err()
        raise ApplicationError(err.message, type=err.code, non_retryable=True)
    return ctx_res.unwrap().tenant_id


def _with_tenant_search_attribute(
    existing: TypedSearchAttributes | object | None,
    tenant_id: str,
) -> TypedSearchAttributes:
    pair = SearchAttributePair(_TENANT_ID_SA_KEY, tenant_id)
    if isinstance(existing, TypedSearchAttributes):
        kept = [
            p for p in existing.search_attributes if p.key.name != TEMPORAL_TENANT_SEARCH_ATTRIBUTE
        ]
        return TypedSearchAttributes([*kept, pair])
    return TypedSearchAttributes([pair])


def _scope_schedule(schedule: Schedule, *, tenant_id: str) -> Schedule:
    action = schedule.action
    if isinstance(action, ScheduleActionStartWorkflow):
        _assert_prefixed_id(action.id, tenant_id=tenant_id, kind="schedule_workflow")
        scoped_action = replace(
            action,
            typed_search_attributes=_with_tenant_search_attribute(
                action.typed_search_attributes, tenant_id
            ),
            headers=_inject_tenant_headers(action.headers, tenant_id),
        )
        return replace(schedule, action=scoped_action)
    return schedule


class _TenantOutboundClientInterceptor(OutboundInterceptor):
    async def start_workflow(self, input: StartWorkflowInput) -> WorkflowHandle[object, object]:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        input.headers = _inject_tenant_headers(input.headers, tenant_id)
        input.search_attributes = _with_tenant_search_attribute(input.search_attributes, tenant_id)
        return await self.next.start_workflow(input)

    async def signal_workflow(self, input: SignalWorkflowInput) -> None:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        input.headers = _inject_tenant_headers(input.headers, tenant_id)
        await self.next.signal_workflow(input)

    async def cancel_workflow(self, input: CancelWorkflowInput) -> None:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        await self.next.cancel_workflow(input)

    async def terminate_workflow(self, input: TerminateWorkflowInput) -> None:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        await self.next.terminate_workflow(input)

    async def describe_workflow(self, input: DescribeWorkflowInput) -> WorkflowExecutionDescription:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        return await self.next.describe_workflow(input)

    def fetch_workflow_history_events(
        self, input: FetchWorkflowHistoryEventsInput
    ) -> WorkflowHistoryEventAsyncIterator:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        return self.next.fetch_workflow_history_events(input)

    async def query_workflow(self, input: QueryWorkflowInput) -> object:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        input.headers = _inject_tenant_headers(input.headers, tenant_id)
        return await self.next.query_workflow(input)

    async def start_workflow_update(
        self, input: StartWorkflowUpdateInput
    ) -> WorkflowUpdateHandle[object]:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="workflow")
        input.headers = _inject_tenant_headers(input.headers, tenant_id)
        return await self.next.start_workflow_update(input)

    async def create_schedule(self, input: CreateScheduleInput) -> ScheduleHandle:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="schedule")
        input.schedule = _scope_schedule(input.schedule, tenant_id=tenant_id)
        input.search_attributes = _with_tenant_search_attribute(input.search_attributes, tenant_id)
        return await self.next.create_schedule(input)

    async def update_schedule(self, input: UpdateScheduleInput) -> None:
        tenant_id = _require_active_tenant_id()
        _assert_prefixed_id(input.id, tenant_id=tenant_id, kind="schedule")
        original_updater = input.updater

        async def _scoped_updater(update_input: ScheduleUpdateInput) -> ScheduleUpdate | None:
            raw_result = original_updater(update_input)
            result = await raw_result if inspect.isawaitable(raw_result) else raw_result
            if result is None:
                return None
            return ScheduleUpdate(
                schedule=_scope_schedule(result.schedule, tenant_id=tenant_id),
                search_attributes=_with_tenant_search_attribute(
                    result.search_attributes, tenant_id
                ),
            )

        input.updater = _scoped_updater
        await self.next.update_schedule(input)

    async def describe_schedule(self, input: DescribeScheduleInput) -> ScheduleDescription:
        _assert_prefixed_id(input.id, tenant_id=_require_active_tenant_id(), kind="schedule")
        return await self.next.describe_schedule(input)

    async def delete_schedule(self, input: DeleteScheduleInput) -> None:
        _assert_prefixed_id(input.id, tenant_id=_require_active_tenant_id(), kind="schedule")
        await self.next.delete_schedule(input)

    async def pause_schedule(self, input: PauseScheduleInput) -> None:
        _assert_prefixed_id(input.id, tenant_id=_require_active_tenant_id(), kind="schedule")
        await self.next.pause_schedule(input)

    async def unpause_schedule(self, input: UnpauseScheduleInput) -> None:
        _assert_prefixed_id(input.id, tenant_id=_require_active_tenant_id(), kind="schedule")
        await self.next.unpause_schedule(input)

    async def trigger_schedule(self, input: TriggerScheduleInput) -> None:
        _assert_prefixed_id(input.id, tenant_id=_require_active_tenant_id(), kind="schedule")
        await self.next.trigger_schedule(input)

    async def backfill_schedule(self, input: BackfillScheduleInput) -> None:
        _assert_prefixed_id(input.id, tenant_id=_require_active_tenant_id(), kind="schedule")
        await self.next.backfill_schedule(input)


class TenantContextClientInterceptor(ClientInterceptor):
    """Temporal Client Interceptor enforcing tenant headers, prefixed IDs, and ``TenantId`` SA."""

    def intercept_client(self, next: OutboundInterceptor) -> OutboundInterceptor:
        return _TenantOutboundClientInterceptor(next)
