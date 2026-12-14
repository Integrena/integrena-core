"""Sandbox-pure Temporal workflows for CRITICAL and DEFAULT notification bulkheads."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow

from notification.domain import DeliveryStatus
from notification.temporal.contracts import (
    COMPILE_NOTIFICATION_ACTIVITY,
    CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME,
    DELIVER_NOTIFICATION_CHANNEL_ACTIVITY,
    NOTIFICATION_DISPATCH_WORKFLOW_NAME,
    CompiledNotificationOutput,
    DeliverChannelActivityInput,
    DeliverChannelActivityOutput,
    NotificationDispatchWorkflowInput,
    NotificationDispatchWorkflowOutput,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_MAX_CONCURRENT_CHANNEL_DELIVERIES = 4


async def _run_notification_dispatch(
    request: NotificationDispatchWorkflowInput,
) -> NotificationDispatchWorkflowOutput:
    compile_retry = build_activity_retry_policy(
        initial_interval_seconds=1.0,
        maximum_interval_seconds=15.0,
        maximum_attempts=4,
    )
    delivery_retry = build_activity_retry_policy(
        initial_interval_seconds=2.0,
        maximum_interval_seconds=60.0,
        maximum_attempts=5,
    )

    if request.retry_delivery_id:
        pending_ids = [request.retry_delivery_id]
        notification_id: str | None = None
        in_app_delivered = False
        suppressed_route_count = 0
    else:
        compiled = await workflow.execute_activity(
            COMPILE_NOTIFICATION_ACTIVITY,
            request,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=compile_retry,
            result_type=CompiledNotificationOutput,
        )
        notification_id = compiled.notification_id
        in_app_delivered = compiled.in_app_delivered
        suppressed_route_count = compiled.suppressed_route_count
        pending_ids = list(compiled.pending_delivery_ids)

    delivered_count = 0
    failed_count = 0

    for offset in range(0, len(pending_ids), _MAX_CONCURRENT_CHANNEL_DELIVERIES):
        batch = pending_ids[offset : offset + _MAX_CONCURRENT_CHANNEL_DELIVERIES]
        # return_exceptions=True guarantees one channel exhausting retries never aborts siblings;
        # asyncio.CancelledError is explicitly re-raised so Temporal cancellation propagates cleanly.
        outcomes = await asyncio.gather(
            *(
                workflow.execute_activity(
                    DELIVER_NOTIFICATION_CHANNEL_ACTIVITY,
                    DeliverChannelActivityInput(delivery_id=did),
                    start_to_close_timeout=timedelta(seconds=30),
                    retry_policy=delivery_retry,
                    result_type=DeliverChannelActivityOutput,
                )
                for did in batch
            ),
            return_exceptions=True,
        )
        for out in outcomes:
            if isinstance(out, asyncio.CancelledError):
                raise out
            if isinstance(out, BaseException):
                failed_count += 1
            elif out.status == DeliveryStatus.DELIVERED.value:
                delivered_count += 1
            else:
                failed_count += 1

    return NotificationDispatchWorkflowOutput(
        notification_id=notification_id,
        in_app_delivered=in_app_delivered,
        delivered_count=delivered_count,
        failed_count=failed_count,
        suppressed_route_count=suppressed_route_count,
    )


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(
        COMPILE_NOTIFICATION_ACTIVITY,
        DELIVER_NOTIFICATION_CHANNEL_ACTIVITY,
    ),
)
@workflow.defn(name=NOTIFICATION_DISPATCH_WORKFLOW_NAME)
class NotificationDispatchWorkflow:
    """Durable notification compiler + external channel delivery workflow (DEFAULT tier)."""

    @workflow.run
    async def run(
        self, request: NotificationDispatchWorkflowInput
    ) -> NotificationDispatchWorkflowOutput:
        return await _run_notification_dispatch(request)


@workflow_tier(
    WorkflowTaskQueue.CRITICAL,
    required_activities=(
        COMPILE_NOTIFICATION_ACTIVITY,
        DELIVER_NOTIFICATION_CHANNEL_ACTIVITY,
    ),
)
@workflow.defn(name=CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME)
class CriticalNotificationDispatchWorkflow:
    """Isolated CRITICAL-tier notification workflow ensuring critical outage alerts bypass DEFAULT traffic."""

    @workflow.run
    async def run(
        self, request: NotificationDispatchWorkflowInput
    ) -> NotificationDispatchWorkflowOutput:
        return await _run_notification_dispatch(request)
