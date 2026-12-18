"""Template rendering and channel delivery strategy ports."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from notification.domain import NotificationDelivery, NotificationRecord, NotificationRoute
from seedwork import DomainError, JsonDict, Result


class TemplateRendererPort(Protocol):
    """SSTI-safe template renderer and secret-scrubbing port."""

    def render(self, template_str: str, context: JsonDict) -> Result[str, DomainError]: ...
    def scrub_payload(self, payload: JsonDict) -> JsonDict: ...
    def scrub_text(self, value: str) -> str: ...


@dataclass(frozen=True)
class ChannelDeliveryReceipt:
    """Structured delivery confirmation returned by a channel strategy."""

    http_status: int | None = None
    external_message_id: str | None = None


@dataclass(frozen=True)
class ChannelDeliveryContext:
    """All immutable data required by a stateless channel delivery strategy."""

    delivery: NotificationDelivery
    record: NotificationRecord
    route: NotificationRoute | None


class NotificationChannelStrategyPort(Protocol):
    """Open/Closed polymorphic strategy port for delivering one notification channel."""

    async def deliver(
        self, context: ChannelDeliveryContext
    ) -> Result[ChannelDeliveryReceipt, DomainError]: ...
