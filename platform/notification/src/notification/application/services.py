"""Co-located CQRS use cases for In-App Notification Inbox, Preferences, Admin Rules, and Retention."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import structlog

from notification.domain import (
    DEFAULT_COOLDOWN_SECONDS,
    WILDCARD_AUDIENCE,
    AlertCategory,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationIdPrefix,
    NotificationInboxItem,
    NotificationRoute,
    NotificationSeverity,
    UserNotificationPreference,
    build_notification_idempotency_key,
    validate_route_channel_config,
)
from notification.ports import NotificationDispatchTriggerPort, NotificationUnitOfWorkPort
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ListInboxQuery:
    user_subject: str
    user_audiences: tuple[str, ...]
    severity: NotificationSeverity | None = None
    category: AlertCategory | None = None
    unread_only: bool = False
    search: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class InboxPageDto:
    items: tuple[NotificationInboxItem, ...]
    total: int
    unread_count: int


@dataclass(frozen=True)
class MarkNotificationReadCommand:
    notification_id: str
    user_subject: str
    user_audiences: tuple[str, ...] = ()


@dataclass(frozen=True)
class MarkAllNotificationsReadCommand:
    user_subject: str
    user_audiences: tuple[str, ...]


@dataclass(frozen=True)
class MarkAllReadResult:
    marked_count: int
    unread_count: int


@dataclass(frozen=True)
class AcknowledgeNotificationCommand:
    notification_id: str
    user_subject: str
    user_audiences: tuple[str, ...] = ()


class NotificationInboxService:
    """Read and mutate per-user in-app notification inbox state."""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], NotificationUnitOfWorkPort],
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._clock = clock or (lambda: datetime.now(UTC))

    async def list_inbox(self, query: ListInboxQuery) -> Result[InboxPageDto, DomainError]:
        clamped_limit = max(1, min(query.limit, 100))
        clamped_offset = max(0, query.offset)
        async with self._uow_factory() as uow:
            items, total = await uow.records.list_inbox(
                user_subject=query.user_subject,
                user_audiences=query.user_audiences,
                severity=query.severity,
                category=query.category,
                unread_only=query.unread_only,
                search=query.search,
                limit=clamped_limit,
                offset=clamped_offset,
            )
            unread = await uow.records.count_unread(
                user_subject=query.user_subject,
                user_audiences=query.user_audiences,
            )
        return Result.ok(InboxPageDto(items=items, total=total, unread_count=unread))

    async def unread_count(
        self, *, user_subject: str, user_audiences: Sequence[str]
    ) -> Result[int, DomainError]:
        async with self._uow_factory() as uow:
            count = await uow.records.count_unread(
                user_subject=user_subject,
                user_audiences=user_audiences,
            )
        return Result.ok(count)

    async def mark_read(self, command: MarkNotificationReadCommand) -> Result[bool, DomainError]:
        async with self._uow_factory() as uow:
            updated = await uow.records.mark_read(
                notification_id=command.notification_id,
                user_subject=command.user_subject,
                user_audiences=command.user_audiences,
                read_at=self._clock(),
            )
            if not updated:
                return Result.fail(
                    NotFoundError(
                        code="NOTIFICATION_NOT_FOUND",
                        message=f"Notification '{command.notification_id}' was not found.",
                    )
                )
            await uow.commit()
        return Result.ok(True)

    async def mark_all_read(
        self, command: MarkAllNotificationsReadCommand
    ) -> Result[MarkAllReadResult, DomainError]:
        async with self._uow_factory() as uow:
            marked = await uow.records.mark_all_read(
                user_subject=command.user_subject,
                user_audiences=command.user_audiences,
                read_at=self._clock(),
            )
            remaining = await uow.records.count_unread(
                user_subject=command.user_subject,
                user_audiences=command.user_audiences,
            )
            await uow.commit()
        return Result.ok(MarkAllReadResult(marked_count=marked, unread_count=remaining))

    async def acknowledge(
        self, command: AcknowledgeNotificationCommand
    ) -> Result[bool, DomainError]:
        async with self._uow_factory() as uow:
            updated = await uow.records.acknowledge(
                notification_id=command.notification_id,
                user_subject=command.user_subject,
                user_audiences=command.user_audiences,
                acknowledged_at=self._clock(),
            )
            if not updated:
                return Result.fail(
                    NotFoundError(
                        code="NOTIFICATION_NOT_FOUND",
                        message=f"Notification '{command.notification_id}' was not found.",
                    )
                )
            await uow.commit()
        return Result.ok(True)


@dataclass(frozen=True)
class UpdateUserPreferenceCommand:
    user_subject: str
    event_type: str
    channel: NotificationChannel
    enabled: bool


class NotificationPreferenceService:
    """Manage per-user notification opt-in/opt-out preferences."""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], NotificationUnitOfWorkPort],
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._clock = clock or (lambda: datetime.now(UTC))

    async def list_for_user(
        self, user_subject: str
    ) -> Result[tuple[UserNotificationPreference, ...], DomainError]:
        async with self._uow_factory() as uow:
            prefs = await uow.preferences.list_for_user(user_subject)
        return Result.ok(prefs)

    async def validate_preference_mutation(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[str, DomainError]:
        cleaned_event = command.event_type.strip()
        if not cleaned_event or len(cleaned_event) > 128:
            return Result.fail(
                ValidationError(
                    code="INVALID_EVENT_TYPE",
                    message="event_type must be between 1 and 128 characters.",
                )
            )
        if not command.enabled:
            async with self._uow_factory() as uow:
                routes = await uow.routes.list_enabled_for_event(cleaned_event)
                if any(
                    route.channel is command.channel and route.non_suppressible for route in routes
                ):
                    return Result.fail(
                        ConflictError(
                            code="NON_SUPPRESSIBLE_ALERT_LOCKED",
                            message=(
                                f"Event '{cleaned_event}' on channel '{command.channel.value}' "
                                "is marked non-suppressible by cell policy and cannot be muted."
                            ),
                            remediation_hint=(
                                "Safety-critical alerts cannot be muted per-user; contact a "
                                "replay administrator to modify the underlying alert rule."
                            ),
                        )
                    )
        return Result.ok(cleaned_event)

    async def update_preference(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[UserNotificationPreference, DomainError]:
        cleaned_event = command.event_type.strip()
        if not cleaned_event or len(cleaned_event) > 128:
            return Result.fail(
                ValidationError(
                    code="INVALID_EVENT_TYPE",
                    message="event_type must be between 1 and 128 characters.",
                )
            )
        async with self._uow_factory() as uow:
            if not command.enabled:
                routes = await uow.routes.list_enabled_for_event(cleaned_event)
                if any(
                    route.channel is command.channel and route.non_suppressible for route in routes
                ):
                    return Result.fail(
                        ConflictError(
                            code="NON_SUPPRESSIBLE_ALERT_LOCKED",
                            message=(
                                f"Event '{cleaned_event}' on channel '{command.channel.value}' "
                                "is marked non-suppressible by cell policy and cannot be muted."
                            ),
                            remediation_hint=(
                                "Safety-critical alerts cannot be muted per-user; contact a "
                                "replay administrator to modify the underlying alert rule."
                            ),
                        )
                    )
            pref = UserNotificationPreference(
                user_subject=command.user_subject,
                event_type=cleaned_event,
                channel=command.channel,
                enabled=command.enabled,
                updated_at=self._clock(),
            )
            saved = await uow.preferences.upsert(pref)
            await uow.commit()
        return Result.ok(saved)


@dataclass(frozen=True)
class UpsertNotificationRouteCommand:
    name: str
    event_type: str
    channel: NotificationChannel
    min_severity: NotificationSeverity
    target_audiences: tuple[str, ...] = (WILDCARD_AUDIENCE,)
    endpoint_url: str | None = None
    secret_ref: str | None = None
    channel_config: JsonDict = field(default_factory=dict)
    cooldown_seconds: int = DEFAULT_COOLDOWN_SECONDS
    non_suppressible: bool = False
    enabled: bool = True
    route_id: str | None = None


@dataclass(frozen=True)
class ListDeliveriesQuery:
    status: DeliveryStatus | None = None
    channel: NotificationChannel | None = None
    notification_id: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class DeliveriesPageDto:
    items: tuple[NotificationDelivery, ...]
    total: int


@dataclass(frozen=True)
class SendTestNotificationCommand:
    event_type: str
    severity: NotificationSeverity
    title: str
    summary: str
    actor_subject: str


class NotificationAdminService:
    """Manage notification routes, delivery audit log, manual retries, and test dispatches."""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], NotificationUnitOfWorkPort],
        dispatcher: NotificationDispatchTriggerPort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._dispatcher = dispatcher
        self._clock = clock or (lambda: datetime.now(UTC))

    async def list_routes(self) -> Result[tuple[NotificationRoute, ...], DomainError]:
        async with self._uow_factory() as uow:
            routes = await uow.routes.list_all()
        return Result.ok(routes)

    async def get_route(self, route_id: str) -> Result[NotificationRoute | None, DomainError]:
        cleaned_id = route_id.strip()
        if not cleaned_id or len(cleaned_id) > 128:
            return Result.fail(
                ValidationError(
                    code="INVALID_NOTIFICATION_ROUTE",
                    message="route_id must be between 1 and 128 characters.",
                )
            )
        async with self._uow_factory() as uow:
            route = await uow.routes.get_by_id(cleaned_id)
        return Result.ok(route)

    def validate_route_command(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[None, DomainError]:
        now = self._clock()
        resolved_id = (
            command.route_id.strip()
            if command.route_id and command.route_id.strip()
            else generate_id(NotificationIdPrefix.ROUTE.value)
        )
        res = self._build_validated_route(
            command,
            resolved_id=resolved_id,
            created_at=now,
            updated_at=now,
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok(None)

    def _build_validated_route(
        self,
        command: UpsertNotificationRouteCommand,
        *,
        resolved_id: str,
        created_at: datetime,
        updated_at: datetime,
    ) -> Result[NotificationRoute, DomainError]:
        name = command.name.strip()
        event_type = command.event_type.strip()
        if not name or not event_type:
            return Result.fail(
                ValidationError(
                    code="INVALID_NOTIFICATION_ROUTE",
                    message="Route name and event_type must be non-empty.",
                )
            )
        validation = validate_route_channel_config(
            channel=command.channel,
            endpoint_url=command.endpoint_url,
            secret_ref=command.secret_ref,
            channel_config=command.channel_config,
            cooldown_seconds=command.cooldown_seconds,
        )
        if validation.is_err:
            return Result.fail(validation.unwrap_err())

        audiences = tuple(
            sorted({item.strip() for item in command.target_audiences if item.strip()})
        ) or (WILDCARD_AUDIENCE,)
        return Result.ok(
            NotificationRoute(
                id=resolved_id,
                name=name,
                event_type=event_type,
                channel=command.channel,
                min_severity=command.min_severity,
                target_audiences=audiences,
                endpoint_url=command.endpoint_url.strip() if command.endpoint_url else None,
                secret_ref=command.secret_ref.strip() if command.secret_ref else None,
                channel_config=dict(command.channel_config),
                cooldown_seconds=command.cooldown_seconds,
                non_suppressible=command.non_suppressible,
                enabled=command.enabled,
                created_at=created_at,
                updated_at=updated_at,
            )
        )

    async def create_route(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        now = self._clock()
        resolved_id = (
            command.route_id.strip()
            if command.route_id and command.route_id.strip()
            else generate_id(NotificationIdPrefix.ROUTE.value)
        )
        route_res = self._build_validated_route(
            command,
            resolved_id=resolved_id,
            created_at=now,
            updated_at=now,
        )
        if route_res.is_err:
            return Result.fail(route_res.unwrap_err())
        async with self._uow_factory() as uow:
            saved = await uow.routes.upsert(route_res.unwrap())
            await uow.commit()
        return Result.ok(saved)

    async def update_route(
        self, route_id: str, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        cleaned_id = route_id.strip()
        if not cleaned_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_NOTIFICATION_ROUTE",
                    message="route_id must be non-empty.",
                )
            )
        now = self._clock()
        async with self._uow_factory() as uow:
            existing = await uow.routes.get_by_id(cleaned_id)
            if existing is None:
                return Result.fail(
                    NotFoundError(
                        code="NOTIFICATION_ROUTE_NOT_FOUND",
                        message=f"Notification route '{cleaned_id}' was not found.",
                    )
                )
            route_res = self._build_validated_route(
                command,
                resolved_id=existing.id,
                created_at=existing.created_at or now,
                updated_at=now,
            )
            if route_res.is_err:
                return Result.fail(route_res.unwrap_err())
            saved = await uow.routes.upsert(route_res.unwrap())
            await uow.commit()
        return Result.ok(saved)

    async def upsert_route(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        """Create a new route when route_id is absent, or update an existing route."""
        if command.route_id and command.route_id.strip():
            return await self.update_route(command.route_id, command)
        return await self.create_route(command)

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]:
        async with self._uow_factory() as uow:
            deleted = await uow.routes.delete(route_id)
            if not deleted:
                return Result.fail(
                    NotFoundError(
                        code="NOTIFICATION_ROUTE_NOT_FOUND",
                        message=f"Notification route '{route_id}' was not found.",
                    )
                )
            await uow.commit()
        return Result.ok(True)

    async def list_deliveries(
        self, query: ListDeliveriesQuery
    ) -> Result[DeliveriesPageDto, DomainError]:
        clamped_limit = max(1, min(query.limit, 100))
        clamped_offset = max(0, query.offset)
        async with self._uow_factory() as uow:
            items, total = await uow.deliveries.list_deliveries(
                status=query.status,
                channel=query.channel,
                notification_id=query.notification_id,
                limit=clamped_limit,
                offset=clamped_offset,
            )
        return Result.ok(DeliveriesPageDto(items=items, total=total))

    async def retry_delivery(self, delivery_id: str) -> Result[str, DomainError]:
        if self._dispatcher is None:
            return Result.fail(
                TransientError(
                    code="NOTIFICATION_DISPATCHER_UNAVAILABLE",
                    message="Temporal notification dispatcher is not configured.",
                    remediation_hint="Ensure Temporal connectivity is configured on the API service.",
                )
            )
        async with self._uow_factory() as uow:
            delivery = await uow.deliveries.get_by_id(delivery_id)
            if delivery is None:
                return Result.fail(
                    NotFoundError(
                        code="NOTIFICATION_DELIVERY_NOT_FOUND",
                        message=f"Notification delivery '{delivery_id}' was not found.",
                    )
                )
            if delivery.channel is NotificationChannel.IN_APP:
                return Result.fail(
                    ConflictError(
                        code="NOTIFICATION_DELIVERY_NOT_RETRYABLE",
                        message="IN_APP deliveries are persisted synchronously and cannot be retried.",
                    )
                )
            if delivery.status is not DeliveryStatus.FAILED:
                return Result.fail(
                    ConflictError(
                        code="NOTIFICATION_DELIVERY_NOT_RETRYABLE",
                        message=(
                            f"Only FAILED deliveries can be manually retried "
                            f"(current status: '{delivery.status.value}')."
                        ),
                        remediation_hint="Wait for PENDING deliveries to settle or inspect DELIVERED entries.",
                    )
                )
            record = await uow.records.get_by_id(delivery.notification_id)
            severity = record.severity if record is not None else NotificationSeverity.HIGH

        # Dispatch durable Temporal workflow without mutating DB state prematurely;
        # Stage 3 DeliverNotificationChannelUseCase atomically transitions FAILED -> DELIVERED/FAILED.
        return await self._dispatcher.dispatch_delivery_retry(
            delivery_id=delivery_id,
            severity=severity,
        )

    async def send_test_notification(
        self, command: SendTestNotificationCommand
    ) -> Result[str, DomainError]:
        if self._dispatcher is None:
            return Result.fail(
                TransientError(
                    code="NOTIFICATION_DISPATCHER_UNAVAILABLE",
                    message="Temporal notification dispatcher is not configured.",
                    remediation_hint="Ensure Temporal connectivity is configured on the API service.",
                )
            )
        token = generate_id("test")
        dedup_key = f"test:{command.event_type}:{token}"
        idempotency_key = build_notification_idempotency_key(
            event_type=command.event_type,
            dedup_key=dedup_key,
            seed_token=token,
        )
        return await self._dispatcher.dispatch(
            event_type=command.event_type.strip(),
            category=AlertCategory.SYSTEM,
            severity=command.severity,
            title=command.title.strip() or f"Test alert ({command.event_type})",
            summary=command.summary.strip()
            or f"Operator-triggered test notification by {command.actor_subject}.",
            dedup_key=dedup_key,
            idempotency_key=idempotency_key,
            source_service="ops-cockpit-test",
            correlation_id=token,
            deep_link_path="/notifications",
            payload={"triggered_by": command.actor_subject, "is_test": True},
        )


@dataclass(frozen=True)
class RetentionPurgeSummary:
    """Summary of chunked notification and cooldown bucket retention cleanup."""

    deleted_records: int
    deleted_cooldown_buckets: int


class NotificationRetentionService:
    """Chunked retention cleanup for expired notification records and cooldown buckets."""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], NotificationUnitOfWorkPort],
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._clock = clock or (lambda: datetime.now(UTC))

    async def purge_expired(
        self,
        *,
        retention_days: int = 90,
        cooldown_retention_days: int = 7,
        batch_size: int = 500,
        yield_seconds: float = 0.1,
    ) -> Result[RetentionPurgeSummary, DomainError]:
        if retention_days <= 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_RETENTION_DAYS",
                    message="retention_days must be positive.",
                )
            )
        if cooldown_retention_days <= 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_COOLDOWN_RETENTION_DAYS",
                    message="cooldown_retention_days must be positive.",
                )
            )
        if batch_size <= 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_SIZE",
                    message="batch_size must be positive.",
                )
            )
        now = self._clock()
        record_cutoff = now - timedelta(days=retention_days)
        cooldown_cutoff = now - timedelta(days=cooldown_retention_days)

        total_deleted_records = 0
        while True:
            async with self._uow_factory() as uow:
                deleted = await uow.records.delete_expired_batch(
                    cutoff=record_cutoff,
                    limit=batch_size,
                )
                await uow.commit()
            total_deleted_records += deleted
            if deleted < batch_size:
                break
            await asyncio.sleep(yield_seconds)

        total_deleted_buckets = 0
        while True:
            async with self._uow_factory() as uow:
                deleted_buckets = await uow.cooldowns.delete_expired_batch(
                    cutoff=cooldown_cutoff,
                    limit=batch_size,
                )
                await uow.commit()
            total_deleted_buckets += deleted_buckets
            if deleted_buckets < batch_size:
                break
            await asyncio.sleep(yield_seconds)

        logger.info(
            "notification_retention_completed",
            retention_days=retention_days,
            cooldown_retention_days=cooldown_retention_days,
            deleted_records=total_deleted_records,
            deleted_cooldown_buckets=total_deleted_buckets,
        )
        return Result.ok(
            RetentionPurgeSummary(
                deleted_records=total_deleted_records,
                deleted_cooldown_buckets=total_deleted_buckets,
            )
        )
