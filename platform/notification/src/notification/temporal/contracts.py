"""Sandbox-pure Temporal workflow and activity DTOs for the platform Notification Engine."""

from __future__ import annotations

from dataclasses import dataclass, field

from notification.domain import AlertCategory, NotificationSeverity

COMPILE_NOTIFICATION_ACTIVITY = "platform.compile_notification"
DELIVER_NOTIFICATION_CHANNEL_ACTIVITY = "platform.deliver_notification_channel"
NOTIFICATION_DISPATCH_WORKFLOW_NAME = "platform.NotificationDispatchWorkflow"
CRITICAL_NOTIFICATION_DISPATCH_WORKFLOW_NAME = "platform.CriticalNotificationDispatchWorkflow"

NOTIFICATION_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "notification.domain",
    "notification.temporal.contracts",
)


@dataclass(frozen=True)
class NotificationDispatchWorkflowInput:
    """Durable workflow input for Stage 2 compile + Stage 3 channel delivery (or direct retry)."""

    event_type: str = ""
    category: str = AlertCategory.SYSTEM.value
    severity: str = NotificationSeverity.INFO.value
    title: str = ""
    summary: str = ""
    dedup_key: str = ""
    idempotency_key: str = ""
    source_service: str = "platform"
    correlation_id: str | None = None
    deep_link_path: str | None = None
    payload: dict[str, str | int | float | bool | None] = field(default_factory=dict)
    recipient_subject: str | None = None
    retry_delivery_id: str | None = None


@dataclass(frozen=True)
class CompiledNotificationOutput:
    """Activity 1 output listing pending external channel delivery IDs."""

    notification_id: str | None
    pending_delivery_ids: list[str]
    in_app_delivered: bool
    suppressed_route_count: int
    matched_route_count: int


@dataclass(frozen=True)
class DeliverChannelActivityInput:
    """Activity 2 input targeting one pending notification_deliveries row."""

    delivery_id: str


@dataclass(frozen=True)
class DeliverChannelActivityOutput:
    """Activity 2 output summarizing external delivery status."""

    delivery_id: str
    status: str
    http_status: int | None = None
    error_code: str | None = None


@dataclass(frozen=True)
class NotificationDispatchWorkflowOutput:
    """Durable summary returned by platform.(Critical)NotificationDispatchWorkflow."""

    notification_id: str | None
    in_app_delivered: bool
    delivered_count: int
    failed_count: int
    suppressed_route_count: int
