"""Co-located CQRS Use Cases for Notification Inbox, Delivery Log, Alert Rules, and Preferences."""

from __future__ import annotations

from dataclasses import dataclass

import structlog

from api.ports import (
    AuthenticatedOperator,
    NotificationAdminPort,
    NotificationInboxPort,
    NotificationPreferencePort,
    PlatformOpsStorePort,
)
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
)
from authz import PlatformCapability
from http_api import (
    validate_audit_resource_id,
    validate_operator_reason,
)
from notification import (
    WILDCARD_AUDIENCE,
    AcknowledgeNotificationCommand,
    AlertCategory,
    DeliveriesPageDto,
    InboxPageDto,
    ListDeliveriesQuery,
    ListInboxQuery,
    MarkAllNotificationsReadCommand,
    MarkAllReadResult,
    MarkNotificationReadCommand,
    NotificationChannel,
    NotificationIdPrefix,
    NotificationRoute,
    NotificationSeverity,
    SendTestNotificationCommand,
    UpdateUserPreferenceCommand,
    UpsertNotificationRouteCommand,
    UserNotificationPreference,
)
from seedwork import DomainError, JsonDict, NotFoundError, Result, generate_id

logger = structlog.get_logger(__name__)


def resolve_operator_audiences(operator: AuthenticatedOperator) -> tuple[str, ...]:
    """Compute inbox audiences strictly from authoritative Local PDP roles + org unit + wildcard."""
    return tuple(
        sorted(
            {
                WILDCARD_AUDIENCE,
                PlatformCapability.OPS_VIEWER.value,
                operator.org_unit_id,
                *operator.roles,
            }
        )
    )


@dataclass(frozen=True)
class ListOperatorInboxQuery:
    operator: AuthenticatedOperator
    severity: NotificationSeverity | None = None
    category: AlertCategory | None = None
    unread_only: bool = False
    search: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class MarkOperatorNotificationReadCommand:
    notification_id: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class AcknowledgeOperatorNotificationCommand:
    notification_id: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class RetryOperatorDeliveryCommand:
    delivery_id: str
    reason: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class RetryDeliveryResultDto:
    delivery_id: str
    workflow_id: str
    audit_log_id: str


@dataclass(frozen=True)
class CreateOperatorRouteCommand:
    name: str
    event_type: str
    channel: NotificationChannel
    min_severity: NotificationSeverity
    target_audiences: tuple[str, ...]
    endpoint_url: str | None
    secret_ref: str | None
    channel_config: JsonDict
    cooldown_seconds: int
    non_suppressible: bool
    enabled: bool
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class UpdateOperatorRouteCommand:
    route_id: str
    name: str
    event_type: str
    channel: NotificationChannel
    min_severity: NotificationSeverity
    target_audiences: tuple[str, ...]
    endpoint_url: str | None
    secret_ref: str | None
    channel_config: JsonDict
    cooldown_seconds: int
    non_suppressible: bool
    enabled: bool
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class DeleteOperatorRouteCommand:
    route_id: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class SendOperatorTestNotificationCommand:
    event_type: str
    severity: NotificationSeverity
    title: str
    summary: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class SendTestResultDto:
    workflow_id: str
    audit_log_id: str


@dataclass(frozen=True)
class UpdateOperatorPreferenceCommand:
    event_type: str
    channel: NotificationChannel
    enabled: bool
    operator: AuthenticatedOperator


class ListNotificationInboxUseCase:
    def __init__(self, *, inbox: NotificationInboxPort) -> None:
        self._inbox = inbox

    async def execute(self, query: ListOperatorInboxQuery) -> Result[InboxPageDto, DomainError]:
        return await self._inbox.list_inbox(
            ListInboxQuery(
                user_subject=query.operator.subject,
                user_audiences=resolve_operator_audiences(query.operator),
                severity=query.severity,
                category=query.category,
                unread_only=query.unread_only,
                search=query.search,
                limit=query.limit,
                offset=query.offset,
            )
        )


class GetUnreadNotificationCountUseCase:
    def __init__(self, *, inbox: NotificationInboxPort) -> None:
        self._inbox = inbox

    async def execute(self, operator: AuthenticatedOperator) -> Result[int, DomainError]:
        return await self._inbox.unread_count(
            user_subject=operator.subject,
            user_audiences=resolve_operator_audiences(operator),
        )


class MarkNotificationReadUseCase:
    def __init__(self, *, inbox: NotificationInboxPort) -> None:
        self._inbox = inbox

    async def execute(
        self, command: MarkOperatorNotificationReadCommand
    ) -> Result[bool, DomainError]:
        return await self._inbox.mark_read(
            MarkNotificationReadCommand(
                notification_id=command.notification_id,
                user_subject=command.operator.subject,
                user_audiences=resolve_operator_audiences(command.operator),
            )
        )


class MarkAllNotificationsReadUseCase:
    def __init__(self, *, inbox: NotificationInboxPort) -> None:
        self._inbox = inbox

    async def execute(
        self, operator: AuthenticatedOperator
    ) -> Result[MarkAllReadResult, DomainError]:
        return await self._inbox.mark_all_read(
            MarkAllNotificationsReadCommand(
                user_subject=operator.subject,
                user_audiences=resolve_operator_audiences(operator),
            )
        )


class AcknowledgeNotificationUseCase:
    def __init__(self, *, inbox: NotificationInboxPort) -> None:
        self._inbox = inbox

    async def execute(
        self, command: AcknowledgeOperatorNotificationCommand
    ) -> Result[bool, DomainError]:
        return await self._inbox.acknowledge(
            AcknowledgeNotificationCommand(
                notification_id=command.notification_id,
                user_subject=command.operator.subject,
                user_audiences=resolve_operator_audiences(command.operator),
            )
        )


class ListNotificationDeliveriesUseCase:
    def __init__(self, *, admin: NotificationAdminPort) -> None:
        self._admin = admin

    async def execute(self, query: ListDeliveriesQuery) -> Result[DeliveriesPageDto, DomainError]:
        return await self._admin.list_deliveries(query)


class RetryNotificationDeliveryUseCase:
    """Fail-closed NERC CIP audited manual retry of a FAILED external channel delivery."""

    def __init__(self, *, admin: NotificationAdminPort, ops_store: PlatformOpsStorePort) -> None:
        self._admin = admin
        self._ops_store = ops_store

    async def execute(
        self, command: RetryOperatorDeliveryCommand
    ) -> Result[RetryDeliveryResultDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.delivery_id, field_name="delivery_id", code="INVALID_DELIVERY_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        reason = reason_res.unwrap()
        metadata = command.operator.audit_context_metadata()
        metadata["delivery_id"] = cleaned_id

        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=PlatformAuditAction.NOTIFICATION_DELIVERY_RETRY.value,
            resource_type="notification_delivery",
            resource_id=cleaned_id,
            reason=reason,
            metadata=metadata,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "notification_delivery_retry_audit_failed",
                delivery_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        retry_res = await self._admin.retry_delivery(cleaned_id)
        if retry_res.is_err:
            err = retry_res.unwrap_err()
            logger.error(
                "notification_delivery_retry_failed",
                delivery_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)

        return Result.ok(
            RetryDeliveryResultDto(
                delivery_id=cleaned_id,
                workflow_id=retry_res.unwrap(),
                audit_log_id=audit_entry.id,
            )
        )


class ListNotificationRoutesUseCase:
    def __init__(self, *, admin: NotificationAdminPort) -> None:
        self._admin = admin

    async def execute(self) -> Result[tuple[NotificationRoute, ...], DomainError]:
        return await self._admin.list_routes()


class CreateNotificationRouteUseCase:
    """Fail-closed NERC CIP audited alert-route creation (validate -> audit -> mutate)."""

    def __init__(self, *, admin: NotificationAdminPort, ops_store: PlatformOpsStorePort) -> None:
        self._admin = admin
        self._ops_store = ops_store

    async def execute(
        self, command: CreateOperatorRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        pre_id = generate_id(NotificationIdPrefix.ROUTE.value)
        upsert_cmd = UpsertNotificationRouteCommand(
            route_id=pre_id,
            name=command.name,
            event_type=command.event_type,
            channel=command.channel,
            min_severity=command.min_severity,
            target_audiences=command.target_audiences,
            endpoint_url=command.endpoint_url,
            secret_ref=command.secret_ref,
            channel_config=command.channel_config,
            cooldown_seconds=command.cooldown_seconds,
            non_suppressible=command.non_suppressible,
            enabled=command.enabled,
        )
        validation = self._admin.validate_route_command(upsert_cmd)
        if validation.is_err:
            return Result.fail(validation.unwrap_err())

        cleaned_name = command.name.strip()
        cleaned_event = command.event_type.strip()
        metadata = command.operator.audit_context_metadata()
        metadata["event_type"] = cleaned_event
        metadata["channel"] = command.channel.value
        audit_res = await self._ops_store.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=command.operator.subject,
                action=PlatformAuditAction.NOTIFICATION_ROUTE_UPSERT.value,
                resource_type="notification_route",
                resource_id=pre_id,
                reason=f"Created notification route '{cleaned_name}' ({command.channel.value})"[
                    :500
                ],
                metadata=metadata,
            )
        )
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "notification_route_create_audit_failed",
                route_id=pre_id,
                error_code=err.code,
            )
            return Result.fail(err)

        create_res = await self._admin.create_route(upsert_cmd)
        if create_res.is_err:
            err = create_res.unwrap_err()
            logger.error(
                "notification_route_create_failed",
                route_id=pre_id,
                error_code=err.code,
            )
            return Result.fail(err)
        return create_res


class UpdateNotificationRouteUseCase:
    """Fail-closed NERC CIP audited alert-route update (validate + exists -> audit -> mutate)."""

    def __init__(self, *, admin: NotificationAdminPort, ops_store: PlatformOpsStorePort) -> None:
        self._admin = admin
        self._ops_store = ops_store

    async def execute(
        self, command: UpdateOperatorRouteCommand
    ) -> Result[NotificationRoute, DomainError]:
        id_res = validate_audit_resource_id(
            command.route_id, field_name="route_id", code="INVALID_NOTIFICATION_ROUTE"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        cleaned_id = id_res.unwrap()

        upsert_cmd = UpsertNotificationRouteCommand(
            route_id=cleaned_id,
            name=command.name,
            event_type=command.event_type,
            channel=command.channel,
            min_severity=command.min_severity,
            target_audiences=command.target_audiences,
            endpoint_url=command.endpoint_url,
            secret_ref=command.secret_ref,
            channel_config=command.channel_config,
            cooldown_seconds=command.cooldown_seconds,
            non_suppressible=command.non_suppressible,
            enabled=command.enabled,
        )
        validation = self._admin.validate_route_command(upsert_cmd)
        if validation.is_err:
            return Result.fail(validation.unwrap_err())

        existing_res = await self._admin.get_route(cleaned_id)
        if existing_res.is_err:
            return Result.fail(existing_res.unwrap_err())
        if existing_res.unwrap() is None:
            return Result.fail(
                NotFoundError(
                    code="NOTIFICATION_ROUTE_NOT_FOUND",
                    message=f"Notification route '{cleaned_id}' was not found.",
                )
            )

        cleaned_name = command.name.strip()
        cleaned_event = command.event_type.strip()
        metadata = command.operator.audit_context_metadata()
        metadata["event_type"] = cleaned_event
        metadata["channel"] = command.channel.value
        audit_res = await self._ops_store.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=command.operator.subject,
                action=PlatformAuditAction.NOTIFICATION_ROUTE_UPSERT.value,
                resource_type="notification_route",
                resource_id=cleaned_id,
                reason=f"Updated notification route '{cleaned_name}' ({command.channel.value})"[
                    :500
                ],
                metadata=metadata,
            )
        )
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "notification_route_update_audit_failed",
                route_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        update_res = await self._admin.update_route(cleaned_id, upsert_cmd)
        if update_res.is_err:
            err = update_res.unwrap_err()
            logger.error(
                "notification_route_update_failed",
                route_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)
        return update_res


class DeleteNotificationRouteUseCase:
    """Fail-closed NERC CIP audited alert-route deletion (validate + exists -> audit -> delete)."""

    def __init__(self, *, admin: NotificationAdminPort, ops_store: PlatformOpsStorePort) -> None:
        self._admin = admin
        self._ops_store = ops_store

    async def execute(self, command: DeleteOperatorRouteCommand) -> Result[bool, DomainError]:
        id_res = validate_audit_resource_id(
            command.route_id, field_name="route_id", code="INVALID_ROUTE_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        cleaned_id = id_res.unwrap()

        existing_res = await self._admin.get_route(cleaned_id)
        if existing_res.is_err:
            return Result.fail(existing_res.unwrap_err())
        existing = existing_res.unwrap()
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="NOTIFICATION_ROUTE_NOT_FOUND",
                    message=f"Notification route '{cleaned_id}' was not found.",
                )
            )

        metadata = command.operator.audit_context_metadata()
        metadata["event_type"] = existing.event_type
        metadata["channel"] = existing.channel.value
        audit_res = await self._ops_store.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=command.operator.subject,
                action=PlatformAuditAction.NOTIFICATION_ROUTE_DELETE.value,
                resource_type="notification_route",
                resource_id=cleaned_id,
                reason=f"Deleted notification route '{existing.name}' ({cleaned_id})"[:500],
                metadata=metadata,
            )
        )
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "notification_route_delete_audit_failed",
                route_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        return await self._admin.delete_route(cleaned_id)


class SendTestNotificationUseCase:
    def __init__(self, *, admin: NotificationAdminPort, ops_store: PlatformOpsStorePort) -> None:
        self._admin = admin
        self._ops_store = ops_store

    async def execute(
        self, command: SendOperatorTestNotificationCommand
    ) -> Result[SendTestResultDto, DomainError]:
        event_res = validate_audit_resource_id(
            command.event_type, field_name="event_type", code="INVALID_EVENT_TYPE"
        )
        if event_res.is_err:
            return Result.fail(event_res.unwrap_err())
        cleaned_event = event_res.unwrap()

        metadata = command.operator.audit_context_metadata()
        metadata["event_type"] = cleaned_event
        metadata["severity"] = command.severity.value
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=PlatformAuditAction.NOTIFICATION_TEST_SEND.value,
            resource_type="notification_test",
            resource_id=cleaned_event,
            reason=f"Sent test notification for '{cleaned_event}' ({command.severity.value})"[:500],
            metadata=metadata,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "notification_test_audit_failed",
                event_type=cleaned_event,
                error_code=err.code,
            )
            return Result.fail(err)

        send_res = await self._admin.send_test_notification(
            SendTestNotificationCommand(
                event_type=cleaned_event,
                severity=command.severity,
                title=command.title,
                summary=command.summary,
                actor_subject=command.operator.subject,
            )
        )
        if send_res.is_err:
            err = send_res.unwrap_err()
            logger.error(
                "notification_test_dispatch_failed",
                event_type=cleaned_event,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)

        return Result.ok(
            SendTestResultDto(
                workflow_id=send_res.unwrap(),
                audit_log_id=audit_entry.id,
            )
        )


class ListUserPreferencesUseCase:
    def __init__(self, *, prefs: NotificationPreferencePort) -> None:
        self._prefs = prefs

    async def execute(
        self, operator: AuthenticatedOperator
    ) -> Result[tuple[UserNotificationPreference, ...], DomainError]:
        return await self._prefs.list_for_user(operator.subject)


class UpdateUserPreferenceUseCase:
    """Fail-closed NERC CIP audited preference update (validate + lock check -> audit -> mutate)."""

    def __init__(
        self,
        *,
        prefs: NotificationPreferencePort,
        ops_store: PlatformOpsStorePort,
    ) -> None:
        self._prefs = prefs
        self._ops_store = ops_store

    async def execute(
        self, command: UpdateOperatorPreferenceCommand
    ) -> Result[UserNotificationPreference, DomainError]:
        pref_cmd = UpdateUserPreferenceCommand(
            user_subject=command.operator.subject,
            event_type=command.event_type,
            channel=command.channel,
            enabled=command.enabled,
        )
        check_res = await self._prefs.validate_preference_mutation(pref_cmd)
        if check_res.is_err:
            return Result.fail(check_res.unwrap_err())
        cleaned_event = check_res.unwrap()

        metadata = command.operator.audit_context_metadata()
        metadata["event_type"] = cleaned_event
        metadata["channel"] = command.channel.value
        metadata["enabled"] = "true" if command.enabled else "false"
        audit_res = await self._ops_store.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=command.operator.subject,
                action=PlatformAuditAction.NOTIFICATION_PREFERENCE_UPDATE.value,
                resource_type="notification_preference",
                resource_id=cleaned_event,  # Guaranteed <= 128 chars; channel stored in metadata
                reason=(
                    f"Set notification preference for '{cleaned_event}' ({command.channel.value}) "
                    f"to {'enabled' if command.enabled else 'muted'}"
                )[:500],
                metadata=metadata,
            )
        )
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "notification_preference_audit_failed",
                event_type=cleaned_event,
                channel=command.channel.value,
                error_code=err.code,
            )
            return Result.fail(err)

        pref_res = await self._prefs.update_preference(
            UpdateUserPreferenceCommand(
                user_subject=command.operator.subject,
                event_type=cleaned_event,
                channel=command.channel,
                enabled=command.enabled,
            )
        )
        if pref_res.is_err:
            err = pref_res.unwrap_err()
            logger.error(
                "notification_preference_update_failed",
                event_type=cleaned_event,
                channel=command.channel.value,
                error_code=err.code,
            )
            return Result.fail(err)
        return pref_res
