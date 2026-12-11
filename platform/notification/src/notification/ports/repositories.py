"""Outbound repository and Unit-of-Work ports for the platform Notification Engine."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from types import TracebackType
from typing import Protocol

from notification.domain import (
    AlertCategory,
    CooldownBucketOutcome,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationInboxItem,
    NotificationRecord,
    NotificationRoute,
    NotificationSeverity,
    NotificationTemplate,
    UserNotificationPreference,
)
from seedwork import DomainError, JsonDict, Result


class NotificationRouteRepositoryPort(Protocol):
    async def list_enabled_for_event(self, event_type: str) -> tuple[NotificationRoute, ...]: ...
    async def list_all(self) -> tuple[NotificationRoute, ...]: ...
    async def get_by_id(self, route_id: str) -> NotificationRoute | None: ...
    async def upsert(self, route: NotificationRoute) -> NotificationRoute: ...
    async def delete(self, route_id: str) -> bool: ...


class NotificationTemplateRepositoryPort(Protocol):
    async def get_template(
        self, event_type: str, channel: NotificationChannel
    ) -> NotificationTemplate | None: ...
    async def upsert(self, template: NotificationTemplate) -> NotificationTemplate: ...


class NotificationCooldownRepositoryPort(Protocol):
    async def claim_or_suppress(
        self,
        *,
        route_id: str,
        dedup_key: str,
        bucket_epoch: int,
        candidate_notification_id: str,
        occurred_at: datetime,
    ) -> CooldownBucketOutcome: ...
    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int: ...


class NotificationRecordRepositoryPort(Protocol):
    async def get_by_id(self, notification_id: str) -> NotificationRecord | None: ...
    async def get_by_idempotency_key(self, idempotency_key: str) -> NotificationRecord | None: ...
    async def insert(self, record: NotificationRecord) -> NotificationRecord: ...
    async def insert_if_absent(
        self, record: NotificationRecord
    ) -> tuple[bool, NotificationRecord]: ...
    async def increment_suppressed_count(self, notification_id: str, delta: int = 1) -> None: ...
    async def list_inbox(
        self,
        *,
        user_subject: str,
        user_audiences: Sequence[str],
        severity: NotificationSeverity | None = None,
        category: AlertCategory | None = None,
        unread_only: bool = False,
        search: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[NotificationInboxItem, ...], int]: ...
    async def count_unread(
        self,
        *,
        user_subject: str,
        user_audiences: Sequence[str],
    ) -> int: ...
    async def mark_read(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        read_at: datetime,
    ) -> bool: ...
    async def mark_all_read(
        self,
        *,
        user_subject: str,
        user_audiences: Sequence[str],
        read_at: datetime,
    ) -> int: ...
    async def acknowledge(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        acknowledged_at: datetime,
    ) -> bool: ...
    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int: ...


class NotificationDeliveryRepositoryPort(Protocol):
    async def get_by_id(self, delivery_id: str) -> NotificationDelivery | None: ...
    async def insert(self, delivery: NotificationDelivery) -> NotificationDelivery: ...
    async def list_deliveries(
        self,
        *,
        status: DeliveryStatus | None = None,
        channel: NotificationChannel | None = None,
        notification_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[NotificationDelivery, ...], int]: ...
    async def record_attempt_result(
        self,
        *,
        delivery_id: str,
        status: DeliveryStatus,
        http_status: int | None,
        error_code: str | None,
        error_message: str | None,
        external_message_id: str | None,
        attempted_at: datetime,
    ) -> NotificationDelivery | None: ...


class UserNotificationPreferenceRepositoryPort(Protocol):
    async def get_preference(
        self,
        *,
        user_subject: str,
        event_type: str,
        channel: NotificationChannel,
    ) -> UserNotificationPreference | None: ...
    async def list_for_user(self, user_subject: str) -> tuple[UserNotificationPreference, ...]: ...
    async def upsert(
        self, preference: UserNotificationPreference
    ) -> UserNotificationPreference: ...


class NotificationUnitOfWorkPort(Protocol):
    """Transactional Unit of Work exposing all notification repositories on one DB session."""

    @property
    def routes(self) -> NotificationRouteRepositoryPort: ...
    @property
    def templates(self) -> NotificationTemplateRepositoryPort: ...
    @property
    def cooldowns(self) -> NotificationCooldownRepositoryPort: ...
    @property
    def records(self) -> NotificationRecordRepositoryPort: ...
    @property
    def deliveries(self) -> NotificationDeliveryRepositoryPort: ...
    @property
    def preferences(self) -> UserNotificationPreferenceRepositoryPort: ...

    async def __aenter__(self) -> NotificationUnitOfWorkPort: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...
    async def commit(self) -> None: ...
    async def rollback(self) -> None: ...


class NotificationDispatchTriggerPort(Protocol):
    """Port for durably triggering Stage 2/3 notification workflows (implemented via Temporal)."""

    async def dispatch(
        self,
        *,
        event_type: str,
        category: AlertCategory,
        severity: NotificationSeverity,
        title: str,
        summary: str,
        dedup_key: str,
        idempotency_key: str,
        source_service: str,
        correlation_id: str | None = None,
        deep_link_path: str | None = None,
        payload: JsonDict | None = None,
        recipient_subject: str | None = None,
    ) -> Result[str, DomainError]: ...

    async def dispatch_delivery_retry(
        self,
        *,
        delivery_id: str,
        severity: NotificationSeverity,
    ) -> Result[str, DomainError]: ...
