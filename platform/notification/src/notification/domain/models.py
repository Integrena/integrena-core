"""Pure immutable domain models and validation rules for the Notification Engine."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime

from notification.domain.constants import (
    DEFAULT_COOLDOWN_SECONDS,
    MAX_COOLDOWN_SECONDS,
    SECRET_BEARING_URL_CHANNELS,
)
from notification.domain.enums import (
    AlertCategory,
    DeliveryStatus,
    NotificationChannel,
    NotificationSeverity,
)
from notification.domain.errors import NotificationRouteError
from seedwork import DomainError, JsonDict, Result


def compute_cooldown_bucket_epoch(occurred_at: datetime, cooldown_seconds: int) -> int:
    """Compute the deterministic integer time-bucket index for atomic storm deduplication."""
    if cooldown_seconds <= 0:
        return 0
    return int(occurred_at.timestamp()) // cooldown_seconds


def build_notification_idempotency_key(
    *,
    event_type: str,
    dedup_key: str,
    seed_token: str,
) -> str:
    """Compute a deterministic SHA-256 idempotency key for a compiled notification record."""
    raw = f"{event_type.strip()}:{dedup_key.strip()}:{seed_token.strip()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


_FORBIDDEN_CONFIG_SECRET_TOKENS: tuple[str, ...] = (
    "password",
    "secret",
    "token",
    "api_key",
    "apikey",
    "routing_key",
    "webhook_url",
    "authorization",
    "bearer",
    "private_key",
)


def _contains_forbidden_secret_key(value: object) -> str | None:
    if isinstance(value, Mapping):
        for raw_key, nested in value.items():
            key_str = str(raw_key)
            lowered = key_str.strip().lower()
            if any(token in lowered for token in _FORBIDDEN_CONFIG_SECRET_TOKENS):
                return key_str
            found = _contains_forbidden_secret_key(nested)
            if found is not None:
                return found
    elif isinstance(value, (list, tuple)):
        for item in value:
            found = _contains_forbidden_secret_key(item)
            if found is not None:
                return found
    return None


def validate_route_channel_config(
    *,
    channel: NotificationChannel,
    endpoint_url: str | None,
    secret_ref: str | None,
    channel_config: JsonDict,
    cooldown_seconds: int,
) -> Result[None, DomainError]:
    """Enforce zero-secrets-in-DB and valid channel/cooldown invariants for a notification route."""
    if cooldown_seconds < 0 or cooldown_seconds > MAX_COOLDOWN_SECONDS:
        return Result.fail(
            NotificationRouteError(
                code="INVALID_COOLDOWN_SECONDS",
                message=(
                    f"cooldown_seconds must be between 0 and {MAX_COOLDOWN_SECONDS}, "
                    f"got {cooldown_seconds}."
                ),
                remediation_hint="Set cooldown_seconds to 0 (no cooldown) or up to 86400 (24h).",
            )
        )

    forbidden_key = _contains_forbidden_secret_key(channel_config)
    if forbidden_key is not None:
        return Result.fail(
            NotificationRouteError(
                code="SECRET_KEY_FORBIDDEN_IN_CHANNEL_CONFIG",
                message=(
                    f"channel_config key '{forbidden_key}' looks like a secret; "
                    "credentials must be stored in secret_store via secret_ref."
                ),
                remediation_hint=(
                    "Remove credential keys from channel_config and reference a mounted secret via secret_ref."
                ),
            )
        )

    cleaned_url = endpoint_url.strip() if endpoint_url else ""
    cleaned_secret = secret_ref.strip() if secret_ref else ""

    if channel in SECRET_BEARING_URL_CHANNELS:
        if cleaned_url:
            return Result.fail(
                NotificationRouteError(
                    code="SECRET_URL_FORBIDDEN_IN_DB",
                    message=(
                        f"Channel '{channel.value}' must store its webhook URL or routing key in "
                        "secret_store via secret_ref, never in endpoint_url."
                    ),
                    remediation_hint=(
                        "Leave endpoint_url empty and provide secret_ref referencing a mounted secret."
                    ),
                )
            )
        if not cleaned_secret:
            return Result.fail(
                NotificationRouteError(
                    code="MISSING_SECRET_REF",
                    message=f"Channel '{channel.value}' requires a non-empty secret_ref.",
                    remediation_hint="Specify a secret_store key name in secret_ref.",
                )
            )

    if channel is NotificationChannel.WEBHOOK:
        if not cleaned_url:
            return Result.fail(
                NotificationRouteError(
                    code="MISSING_WEBHOOK_ENDPOINT",
                    message="WEBHOOK channel requires a non-empty endpoint_url.",
                    remediation_hint="Provide the target HTTPS webhook URL.",
                )
            )
        if not cleaned_secret:
            return Result.fail(
                NotificationRouteError(
                    code="MISSING_WEBHOOK_SIGNING_SECRET_REF",
                    message="WEBHOOK channel requires secret_ref for HMAC-SHA256 signing.",
                    remediation_hint="Provide a secret_store key name for HMAC signing.",
                )
            )

    if channel is NotificationChannel.EMAIL:
        smtp_host = channel_config.get("smtp_host")
        recipients = channel_config.get("to_addresses")
        raw_port = channel_config.get("smtp_port", 587)
        if not isinstance(smtp_host, str) or not smtp_host.strip():
            return Result.fail(
                NotificationRouteError(
                    code="MISSING_SMTP_HOST",
                    message="EMAIL channel requires channel_config.smtp_host.",
                    remediation_hint="Set channel_config.smtp_host (e.g., smtp.example.internal).",
                )
            )
        if (
            not isinstance(raw_port, int)
            or isinstance(raw_port, bool)
            or raw_port < 1
            or raw_port > 65535
        ):
            return Result.fail(
                NotificationRouteError(
                    code="INVALID_SMTP_PORT",
                    message="EMAIL channel_config.smtp_port must be an integer between 1 and 65535.",
                    remediation_hint="Set channel_config.smtp_port to 587 (STARTTLS) or 465/25.",
                )
            )
        if not isinstance(recipients, list) or not any(
            isinstance(addr, str) and addr.strip() for addr in recipients
        ):
            return Result.fail(
                NotificationRouteError(
                    code="MISSING_EMAIL_RECIPIENTS",
                    message="EMAIL channel requires at least one recipient in channel_config.to_addresses.",
                    remediation_hint="Provide a list of recipient email addresses.",
                )
            )

    return Result.ok(None)


@dataclass(frozen=True)
class NotificationRoute:
    """Configurable alert routing rule mapping an event_type to a channel & audience."""

    id: str
    name: str
    event_type: str
    channel: NotificationChannel
    min_severity: NotificationSeverity
    target_audiences: tuple[str, ...]
    endpoint_url: str | None = None
    secret_ref: str | None = None
    channel_config: JsonDict = field(default_factory=dict)
    cooldown_seconds: int = DEFAULT_COOLDOWN_SECONDS
    non_suppressible: bool = False
    enabled: bool = True
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True)
class NotificationTemplate:
    """Jinja2 subject/body template for rendering a notification event on a channel."""

    id: str
    event_type: str
    channel: NotificationChannel
    subject_template: str
    body_template: str
    updated_at: datetime | None = None


@dataclass(frozen=True)
class CooldownBucketOutcome:
    """Atomic PostgreSQL cooldown bucket evaluation result."""

    is_fresh: bool
    first_notification_id: str
    suppressed_count: int


@dataclass(frozen=True)
class NotificationRecord:
    """Immutable compiled notification alert powering both inbox views and external deliveries."""

    id: str
    event_type: str
    category: AlertCategory
    severity: NotificationSeverity
    title: str
    body: str
    dedup_key: str
    idempotency_key: str
    source_service: str
    correlation_id: str | None
    deep_link_path: str | None
    payload: JsonDict
    target_audiences: tuple[str, ...]
    recipient_subject: str | None
    suppressed_count: int
    created_at: datetime
    non_suppressible: bool = False


@dataclass(frozen=True)
class NotificationDelivery:
    """Per-channel delivery execution and audit record."""

    id: str
    notification_id: str
    route_id: str | None
    route_name: str
    channel: NotificationChannel
    status: DeliveryStatus
    attempt_count: int
    http_status: int | None
    error_code: str | None
    error_message: str | None
    external_message_id: str | None
    last_attempt_at: datetime | None
    delivered_at: datetime | None
    created_at: datetime
    rendered_title: str | None = None
    rendered_body: str | None = None


@dataclass(frozen=True)
class NotificationInboxItem:
    """Notification record enriched with per-user read/acknowledge/dismiss state."""

    record: NotificationRecord
    is_read: bool
    read_at: datetime | None
    acknowledged_at: datetime | None
    dismissed_at: datetime | None


@dataclass(frozen=True)
class UserNotificationPreference:
    """Per-user opt-in/opt-out preference for a specific event_type and channel."""

    user_subject: str
    event_type: str
    channel: NotificationChannel
    enabled: bool
    updated_at: datetime | None = None


@dataclass(frozen=True)
class EmitNotificationRequest:
    """Domain-agnostic request to emit an operational notification."""

    event_type: str
    category: AlertCategory
    severity: NotificationSeverity
    title: str
    summary: str
    dedup_key: str
    idempotency_key: str
    source_service: str
    correlation_id: str | None = None
    deep_link_path: str | None = None
    payload: JsonDict = field(default_factory=dict)
    recipient_subject: str | None = None


@dataclass(frozen=True)
class CompileNotificationResult:
    """Outcome of Stage 2 notification compilation."""

    notification_id: str | None
    pending_delivery_ids: tuple[str, ...]
    in_app_delivered: bool
    suppressed_route_count: int
    matched_route_count: int
