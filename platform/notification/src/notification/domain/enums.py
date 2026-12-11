"""Pure domain enums for the platform Notification Engine."""

from __future__ import annotations

from enum import StrEnum


class NotificationChannel(StrEnum):
    """Supported notification delivery channels (Open/Closed strategy registry)."""

    IN_APP = "IN_APP"
    EMAIL = "EMAIL"
    WEBHOOK = "WEBHOOK"
    SLACK = "SLACK"
    TEAMS = "TEAMS"
    PAGERDUTY = "PAGERDUTY"
    LOCAL_SINK = "LOCAL_SINK"


class NotificationSeverity(StrEnum):
    """Operational alert severity tiers controlling bulkhead routing and UI triage."""

    INFO = "INFO"
    WARNING = "WARNING"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


SEVERITY_ORDER: dict[NotificationSeverity, int] = {
    NotificationSeverity.INFO: 10,
    NotificationSeverity.WARNING: 20,
    NotificationSeverity.HIGH: 30,
    NotificationSeverity.CRITICAL: 40,
}


def meets_minimum_severity(
    actual: NotificationSeverity,
    minimum: NotificationSeverity,
) -> bool:
    """Return True when ``actual`` severity is at or above ``minimum``."""
    return SEVERITY_ORDER[actual] >= SEVERITY_ORDER[minimum]


class DeliveryStatus(StrEnum):
    """Lifecycle states for per-channel notification delivery records."""

    PENDING = "PENDING"
    DELIVERED = "DELIVERED"
    FAILED = "FAILED"


class AlertCategory(StrEnum):
    """Domain-agnostic operational alert categories for inbox filtering."""

    OUTAGE = "OUTAGE"
    DATA_QUALITY = "DATA_QUALITY"
    SYNC = "SYNC"
    REPLAY = "REPLAY"
    SECURITY = "SECURITY"
    SYSTEM = "SYSTEM"
