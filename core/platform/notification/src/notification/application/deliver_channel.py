"""Stage 3 stateless channel delivery use case using Open/Closed strategy registry."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog

from notification.domain import (
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationDeliveryError,
    NotificationTerminalDeliveryError,
)
from notification.ports import (
    ChannelDeliveryContext,
    NotificationChannelStrategyPort,
    NotificationUnitOfWorkPort,
)
from seedwork import DomainError, NotFoundError, Result

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class DeliverNotificationChannelCommand:
    """Co-located CQRS command for Stage 3 external delivery of one notification channel."""

    delivery_id: str


class DeliverNotificationChannelUseCase:
    """Execute one channel delivery strategy and persist its structured attempt result."""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], NotificationUnitOfWorkPort],
        strategies: Mapping[NotificationChannel, NotificationChannelStrategyPort],
        text_scrubber: Callable[[str], str] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._strategies = dict(strategies)
        self._text_scrubber = text_scrubber
        self._clock = clock or (lambda: datetime.now(UTC))

    async def execute(
        self, command: DeliverNotificationChannelCommand
    ) -> Result[NotificationDelivery, DomainError]:
        async with self._uow_factory() as uow:
            delivery = await uow.deliveries.get_by_id(command.delivery_id)
            if delivery is None:
                return Result.fail(
                    NotFoundError(
                        code="NOTIFICATION_DELIVERY_NOT_FOUND",
                        message=f"Notification delivery '{command.delivery_id}' was not found.",
                    )
                )
            if delivery.status is DeliveryStatus.DELIVERED:
                return Result.ok(delivery)

            record = await uow.records.get_by_id(delivery.notification_id)
            if record is None:
                return Result.fail(
                    NotFoundError(
                        code="NOTIFICATION_RECORD_NOT_FOUND",
                        message=f"Notification record '{delivery.notification_id}' was not found.",
                    )
                )
            route = (
                await uow.routes.get_by_id(delivery.route_id)
                if delivery.route_id is not None
                else None
            )

        strategy = self._strategies.get(delivery.channel)
        now = self._clock()
        if strategy is None:
            missing_err = NotificationTerminalDeliveryError(
                code="CHANNEL_STRATEGY_UNAVAILABLE",
                message=f"No delivery strategy configured for channel '{delivery.channel.value}'.",
                remediation_hint="Register a channel strategy in the worker Composition Root.",
            )
            await self._persist_failure(
                delivery_id=delivery.id,
                err=missing_err,
                attempted_at=now,
            )
            return Result.fail(missing_err)

        context = ChannelDeliveryContext(delivery=delivery, record=record, route=route)
        outcome = await strategy.deliver(context)
        if outcome.is_err:
            err = outcome.unwrap_err()
            await self._persist_failure(
                delivery_id=delivery.id,
                err=err,
                attempted_at=now,
            )
            logger.error(
                "notification_channel_delivery_failed",
                delivery_id=delivery.id,
                channel=delivery.channel.value,
                error_code=err.code,
                retryable=err.retryable,
            )
            return Result.fail(err)

        receipt = outcome.unwrap()
        async with self._uow_factory() as uow:
            updated = await uow.deliveries.record_attempt_result(
                delivery_id=delivery.id,
                status=DeliveryStatus.DELIVERED,
                http_status=receipt.http_status,
                error_code=None,
                error_message=None,
                external_message_id=receipt.external_message_id,
                attempted_at=now,
            )
            await uow.commit()
        logger.info(
            "notification_channel_delivery_succeeded",
            delivery_id=delivery.id,
            channel=delivery.channel.value,
            http_status=receipt.http_status,
        )
        return Result.ok(updated if updated is not None else delivery)

    async def _persist_failure(
        self,
        *,
        delivery_id: str,
        err: DomainError,
        attempted_at: datetime,
    ) -> None:
        http_status: int | None = None
        if isinstance(err, (NotificationDeliveryError, NotificationTerminalDeliveryError)):
            http_status = err.http_status
        safe_message = (
            self._text_scrubber(err.message) if self._text_scrubber is not None else err.message
        )
        async with self._uow_factory() as uow:
            await uow.deliveries.record_attempt_result(
                delivery_id=delivery_id,
                status=DeliveryStatus.FAILED,
                http_status=http_status,
                error_code=err.code,
                error_message=safe_message[:500],
                external_message_id=None,
                attempted_at=attempted_at,
            )
            await uow.commit()
