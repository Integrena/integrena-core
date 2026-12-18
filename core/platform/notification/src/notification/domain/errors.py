"""First-class typed DomainError hierarchy for the platform Notification Engine."""

from __future__ import annotations

from dataclasses import dataclass

from seedwork import DomainError, ErrorCategory, TransientError, ValidationError


@dataclass(frozen=True)
class NotificationRouteError(ValidationError):
    """Invalid or misconfigured notification routing rule."""


@dataclass(frozen=True)
class NotificationTemplateError(ValidationError):
    """Template compilation or rendering failure."""


@dataclass(frozen=True)
class NotificationDeliveryError(TransientError):
    """Retryable transient delivery failure for an external channel."""

    http_status: int | None = None


@dataclass(frozen=True)
class NotificationTerminalDeliveryError(ValidationError):
    """Non-retryable terminal delivery failure (e.g., SSRF violation, missing secret, HTTP 4xx)."""

    http_status: int | None = None


@dataclass(frozen=True)
class NotificationSuppressedError(DomainError):
    """Informational outcome indicating a notification was suppressed by cooldown or preference."""

    category: ErrorCategory = ErrorCategory.CONFLICT
    retryable: bool = False
