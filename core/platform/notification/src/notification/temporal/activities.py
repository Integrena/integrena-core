"""Multi-tier Temporal activities for Stage 2 compilation and Stage 3 external channel delivery."""

from __future__ import annotations

from temporalio import activity

from notification.application import (
    CompileNotificationCommand,
    CompileNotificationUseCase,
    DeliverNotificationChannelCommand,
    DeliverNotificationChannelUseCase,
)
from notification.domain import (
    AlertCategory,
    DeliveryStatus,
    NotificationDeliveryError,
    NotificationSeverity,
    NotificationTerminalDeliveryError,
)
from notification.temporal.contracts import (
    COMPILE_NOTIFICATION_ACTIVITY,
    DELIVER_NOTIFICATION_CHANNEL_ACTIVITY,
    CompiledNotificationOutput,
    DeliverChannelActivityInput,
    DeliverChannelActivityOutput,
    NotificationDispatchWorkflowInput,
)
from seedwork import ValidationError
from temporal import (
    WorkflowTaskQueue,
    activity_tier,
    raise_temporal_for_domain_error,
)


class NotificationActivities:
    """Host-side Temporal activities shared cleanly across CRITICAL and DEFAULT worker pools."""

    def __init__(
        self,
        *,
        compile_use_case: CompileNotificationUseCase,
        deliver_use_case: DeliverNotificationChannelUseCase,
    ) -> None:
        self._compile = compile_use_case
        self._deliver = deliver_use_case

    @activity_tier((WorkflowTaskQueue.CRITICAL, WorkflowTaskQueue.DEFAULT))
    @activity.defn(name=COMPILE_NOTIFICATION_ACTIVITY)
    async def compile_notification(
        self, request: NotificationDispatchWorkflowInput
    ) -> CompiledNotificationOutput:
        try:
            category = AlertCategory(request.category)
        except ValueError:
            raise_temporal_for_domain_error(
                ValidationError(
                    code="INVALID_ALERT_CATEGORY",
                    message=f"Unsupported notification category '{request.category}'.",
                )
            )
        try:
            severity = NotificationSeverity(request.severity)
        except ValueError:
            raise_temporal_for_domain_error(
                ValidationError(
                    code="INVALID_ALERT_SEVERITY",
                    message=f"Unsupported notification severity '{request.severity}'.",
                )
            )
        cmd = CompileNotificationCommand(
            event_type=request.event_type,
            category=category,
            severity=severity,
            title=request.title,
            summary=request.summary,
            dedup_key=request.dedup_key,
            idempotency_key=request.idempotency_key,
            source_service=request.source_service,
            correlation_id=request.correlation_id,
            deep_link_path=request.deep_link_path,
            payload={k: v for k, v in request.payload.items()},
            recipient_subject=request.recipient_subject,
        )
        res = await self._compile.execute(cmd)
        if res.is_err:
            raise_temporal_for_domain_error(res.unwrap_err())
        out = res.unwrap()
        return CompiledNotificationOutput(
            notification_id=out.notification_id,
            pending_delivery_ids=list(out.pending_delivery_ids),
            in_app_delivered=out.in_app_delivered,
            suppressed_route_count=out.suppressed_route_count,
            matched_route_count=out.matched_route_count,
        )

    @activity_tier((WorkflowTaskQueue.CRITICAL, WorkflowTaskQueue.DEFAULT))
    @activity.defn(name=DELIVER_NOTIFICATION_CHANNEL_ACTIVITY)
    async def deliver_notification_channel(
        self, request: DeliverChannelActivityInput
    ) -> DeliverChannelActivityOutput:
        res = await self._deliver.execute(
            DeliverNotificationChannelCommand(delivery_id=request.delivery_id)
        )
        if res.is_err:
            err = res.unwrap_err()
            if isinstance(err, NotificationDeliveryError):
                # Retryable transient failure (429/5xx/timeout) -> let Temporal retry with backoff.
                raise_temporal_for_domain_error(err)
            # Terminal failure (SSRF/4xx/missing secret) is already recorded as FAILED in PostgreSQL;
            # return cleanly so sibling channel deliveries still complete.
            http_status = (
                err.http_status if isinstance(err, NotificationTerminalDeliveryError) else None
            )
            return DeliverChannelActivityOutput(
                delivery_id=request.delivery_id,
                status=DeliveryStatus.FAILED.value,
                http_status=http_status,
                error_code=err.code,
            )
        delivered = res.unwrap()
        return DeliverChannelActivityOutput(
            delivery_id=delivered.id,
            status=delivered.status.value,
            http_status=delivered.http_status,
            error_code=delivered.error_code,
        )
