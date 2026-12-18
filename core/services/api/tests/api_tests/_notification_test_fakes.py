"""Typed in-memory fakes for notification inbox, preferences, and admin API tests."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from notification import (
    AcknowledgeNotificationCommand,
    DeliveriesPageDto,
    InboxPageDto,
    ListDeliveriesQuery,
    ListInboxQuery,
    MarkAllNotificationsReadCommand,
    MarkAllReadResult,
    MarkNotificationReadCommand,
    NotificationRoute,
    SendTestNotificationCommand,
    UpdateUserPreferenceCommand,
    UpsertNotificationRouteCommand,
    UserNotificationPreference,
    validate_route_channel_config,
)
from seedwork import ConflictError, DomainError, NotFoundError, Result, ValidationError


class StubInboxPort:
    """In-memory notification inbox stub tracking resolved audiences."""

    def __init__(self) -> None:
        self.last_audiences: tuple[str, ...] = ()

    async def list_inbox(self, query: ListInboxQuery) -> Result[InboxPageDto, DomainError]:
        self.last_audiences = query.user_audiences
        return Result.ok(InboxPageDto(items=(), total=0, unread_count=2))

    async def unread_count(
        self, *, user_subject: str, user_audiences: Sequence[str]
    ) -> Result[int, DomainError]:
        _ = user_subject
        self.last_audiences = tuple(user_audiences)
        return Result.ok(2)

    async def mark_read(self, command: MarkNotificationReadCommand) -> Result[bool, DomainError]:
        self.last_audiences = command.user_audiences
        if command.notification_id == "ntf_other_user":
            return Result.fail(NotFoundError(code="NOTIFICATION_NOT_FOUND", message="Not visible."))
        return Result.ok(True)

    async def mark_all_read(
        self, command: MarkAllNotificationsReadCommand
    ) -> Result[MarkAllReadResult, DomainError]:
        self.last_audiences = command.user_audiences
        return Result.ok(MarkAllReadResult(marked_count=2, unread_count=1))

    async def acknowledge(
        self, command: AcknowledgeNotificationCommand
    ) -> Result[bool, DomainError]:
        self.last_audiences = command.user_audiences
        return Result.ok(True)


class StubPrefsPort:
    """In-memory notification preferences stub enforcing non-suppressible lock rules."""

    def __init__(self) -> None:
        self.updated: list[UpdateUserPreferenceCommand] = []

    async def list_for_user(
        self, user_subject: str
    ) -> Result[tuple[UserNotificationPreference, ...], DomainError]:
        _ = user_subject
        return Result.ok(())

    async def validate_preference_mutation(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[str, DomainError]:
        cleaned = command.event_type.strip()
        if not cleaned or len(cleaned) > 128:
            return Result.fail(
                ValidationError(code="INVALID_EVENT_TYPE", message="Invalid event_type.")
            )
        if cleaned == "energy.outage.escalated" and not command.enabled:
            return Result.fail(
                ConflictError(code="NON_SUPPRESSIBLE_ALERT_LOCKED", message="Locked by policy.")
            )
        return Result.ok(cleaned)

    async def update_preference(
        self, command: UpdateUserPreferenceCommand
    ) -> Result[UserNotificationPreference, DomainError]:
        check = await self.validate_preference_mutation(command)
        if check.is_err:
            return Result.fail(check.unwrap_err())
        self.updated.append(command)
        return Result.ok(
            UserNotificationPreference(
                user_subject=command.user_subject,
                event_type=check.unwrap(),
                channel=command.channel,
                enabled=command.enabled,
                updated_at=datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC),
            )
        )


class StubAdminPort:
    """In-memory notification admin stub for route CRUD, delivery retries, and test sends."""

    def __init__(self, existing_routes: dict[str, NotificationRoute] | None = None) -> None:
        self.routes: dict[str, NotificationRoute] = dict(existing_routes or {})
        self.created: list[UpsertNotificationRouteCommand] = []
        self.deleted: list[str] = []
        self.retried: list[str] = []
        self.tested: list[SendTestNotificationCommand] = []

    async def list_routes(self) -> Result[tuple[NotificationRoute, ...], DomainError]:
        return Result.ok(tuple(self.routes.values()))

    async def get_route(self, route_id: str) -> Result[NotificationRoute | None, DomainError]:
        return Result.ok(self.routes.get(route_id))

    def validate_route_command(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[None, DomainError]:
        if not command.name.strip() or not command.event_type.strip():
            return Result.fail(
                ValidationError(code="INVALID_NOTIFICATION_ROUTE", message="Missing name/event.")
            )
        return validate_route_channel_config(
            channel=command.channel,
            endpoint_url=command.endpoint_url,
            secret_ref=command.secret_ref,
            channel_config=command.channel_config,
            cooldown_seconds=command.cooldown_seconds,
        )

    async def create_route(
        self, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        self.created.append(command)
        route = NotificationRoute(
            id=command.route_id or "nrt_created",
            name=command.name,
            event_type=command.event_type,
            channel=command.channel,
            min_severity=command.min_severity,
            target_audiences=command.target_audiences,
        )
        self.routes[route.id] = route
        return Result.ok(route)

    async def update_route(
        self, route_id: str, command: UpsertNotificationRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        if route_id not in self.routes:
            return Result.fail(
                NotFoundError(code="NOTIFICATION_ROUTE_NOT_FOUND", message=f"Missing {route_id}")
            )
        route = NotificationRoute(
            id=route_id,
            name=command.name,
            event_type=command.event_type,
            channel=command.channel,
            min_severity=command.min_severity,
            target_audiences=command.target_audiences,
        )
        self.routes[route_id] = route
        return Result.ok(route)

    async def delete_route(self, route_id: str) -> Result[bool, DomainError]:
        if route_id not in self.routes:
            return Result.fail(
                NotFoundError(code="NOTIFICATION_ROUTE_NOT_FOUND", message=f"Missing {route_id}")
            )
        del self.routes[route_id]
        self.deleted.append(route_id)
        return Result.ok(True)

    async def list_deliveries(
        self, query: ListDeliveriesQuery
    ) -> Result[DeliveriesPageDto, DomainError]:
        _ = query
        return Result.ok(DeliveriesPageDto(items=(), total=0))

    async def retry_delivery(self, delivery_id: str) -> Result[str, DomainError]:
        if delivery_id == "ndl_delivered":
            return Result.fail(
                ConflictError(code="NOTIFICATION_DELIVERY_NOT_RETRYABLE", message="Already sent.")
            )
        self.retried.append(delivery_id)
        return Result.ok(f"ntf-retry-{delivery_id}")

    async def send_test_notification(
        self, command: SendTestNotificationCommand
    ) -> Result[str, DomainError]:
        self.tested.append(command)
        return Result.ok("ntf-test-wf")
