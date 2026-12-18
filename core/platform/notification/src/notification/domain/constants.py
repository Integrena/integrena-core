"""Pure domain constants and built-in fallback templates for the Notification Engine."""

from __future__ import annotations

from enum import StrEnum

from notification.domain.enums import NotificationChannel


class NotificationIdPrefix(StrEnum):
    """Prefix-based cryptographic ID namespaces for notification aggregates."""

    NOTIFICATION = "ntf"
    ROUTE = "nrt"
    DELIVERY = "ndl"
    TEMPLATE = "ntp"
    PREFERENCE = "npr"
    COOLDOWN_BUCKET = "ncb"
    INBOX_STATE = "nis"


DEFAULT_COOLDOWN_SECONDS: int = 900
MAX_COOLDOWN_SECONDS: int = 86_400
WILDCARD_AUDIENCE: str = "*"

# Channels whose destination URL or routing key IS a bearer credential and MUST live in secret_store.
SECRET_BEARING_URL_CHANNELS: frozenset[NotificationChannel] = frozenset(
    {
        NotificationChannel.SLACK,
        NotificationChannel.TEAMS,
        NotificationChannel.PAGERDUTY,
    }
)

EXTERNAL_DELIVERY_CHANNELS: frozenset[NotificationChannel] = frozenset(
    {
        NotificationChannel.EMAIL,
        NotificationChannel.WEBHOOK,
        NotificationChannel.SLACK,
        NotificationChannel.TEAMS,
        NotificationChannel.PAGERDUTY,
        NotificationChannel.LOCAL_SINK,
    }
)

DEFAULT_SUBJECT_TEMPLATE: str = "[{{ severity }}] {{ title }}"
DEFAULT_BODY_TEMPLATE: str = "{{ summary }}"
