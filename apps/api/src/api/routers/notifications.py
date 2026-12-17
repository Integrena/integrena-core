"""Pure HTTP FastAPI router for Notification Inbox, Delivery Log, Alert Rules, and Preferences."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

import structlog
from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field, field_validator

from api.application.notifications import (
    AcknowledgeNotificationUseCase,
    AcknowledgeOperatorNotificationCommand,
    CreateNotificationRouteUseCase,
    CreateOperatorRouteCommand,
    DeleteNotificationRouteUseCase,
    DeleteOperatorRouteCommand,
    GetUnreadNotificationCountUseCase,
    ListNotificationDeliveriesUseCase,
    ListNotificationInboxUseCase,
    ListNotificationRoutesUseCase,
    ListOperatorInboxQuery,
    ListUserPreferencesUseCase,
    MarkAllNotificationsReadUseCase,
    MarkNotificationReadUseCase,
    MarkOperatorNotificationReadCommand,
    RetryNotificationDeliveryUseCase,
    RetryOperatorDeliveryCommand,
    SendOperatorTestNotificationCommand,
    SendTestNotificationUseCase,
    UpdateNotificationRouteUseCase,
    UpdateOperatorPreferenceCommand,
    UpdateOperatorRouteCommand,
    UpdateUserPreferenceUseCase,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import (
    ApiRuntime,
    AuthenticatedOperator,
    NotificationAdminPort,
    NotificationInboxPort,
    NotificationPreferencePort,
)
from api.routers.errors import raise_http_for_domain_error, require_ops_store
from authz import PlatformCapability
from notification import (
    WILDCARD_AUDIENCE,
    AlertCategory,
    DeliveryStatus,
    ListDeliveriesQuery,
    NotificationChannel,
    NotificationRoute,
    NotificationSeverity,
)
from seedwork import JsonDict, TransientError

logger = structlog.get_logger(__name__)
router = APIRouter(prefix="/api/v1/notifications", tags=["notifications"])


def _require_inbox(runtime: ApiRuntime) -> NotificationInboxPort:
    if runtime.notification_inbox is None:
        logger.error("notification_inbox_runtime_not_configured")
        raise_http_for_domain_error(
            TransientError(
                code="NOTIFICATION_SERVICE_UNAVAILABLE",
                message="Notification inbox service is not configured.",
                remediation_hint="Verify PostgreSQL and notification service wiring on ApiRuntime.",
            )
        )
    return runtime.notification_inbox


def _require_admin(runtime: ApiRuntime) -> NotificationAdminPort:
    if runtime.notification_admin is None:
        logger.error("notification_admin_runtime_not_configured")
        raise_http_for_domain_error(
            TransientError(
                code="NOTIFICATION_SERVICE_UNAVAILABLE",
                message="Notification admin service is not configured.",
                remediation_hint="Verify PostgreSQL and notification service wiring on ApiRuntime.",
            )
        )
    return runtime.notification_admin


def _require_prefs(runtime: ApiRuntime) -> NotificationPreferencePort:
    if runtime.notification_prefs is None:
        logger.error("notification_prefs_runtime_not_configured")
        raise_http_for_domain_error(
            TransientError(
                code="NOTIFICATION_SERVICE_UNAVAILABLE",
                message="Notification preference service is not configured.",
                remediation_hint="Verify PostgreSQL and notification service wiring on ApiRuntime.",
            )
        )
    return runtime.notification_prefs


class InboxItemResponse(BaseModel):
    id: str
    event_type: str
    category: str
    severity: str
    title: str
    body: str
    dedup_key: str
    source_service: str
    correlation_id: str | None
    deep_link_path: str | None
    suppressed_count: int
    created_at: datetime
    is_read: bool
    read_at: datetime | None
    acknowledged_at: datetime | None


class InboxListResponse(BaseModel):
    items: list[InboxItemResponse]
    total: int
    unread_count: int


class UnreadCountResponse(BaseModel):
    unread_count: int


class AckResponse(BaseModel):
    ok: bool


class DeleteRouteResponse(BaseModel):
    deleted: bool


class DeliveryItemResponse(BaseModel):
    id: str
    notification_id: str
    route_id: str | None
    route_name: str
    channel: str
    status: str
    attempt_count: int
    http_status: int | None
    error_code: str | None
    error_message: str | None
    external_message_id: str | None
    last_attempt_at: datetime | None
    delivered_at: datetime | None
    created_at: datetime


class DeliveryListResponse(BaseModel):
    items: list[DeliveryItemResponse]
    total: int


class RouteResponse(BaseModel):
    id: str
    name: str
    event_type: str
    channel: str
    min_severity: str
    target_audiences: list[str]
    endpoint_url: str | None
    secret_ref: str | None
    has_secret_ref: bool
    channel_config: JsonDict
    cooldown_seconds: int
    non_suppressible: bool
    enabled: bool
    created_at: datetime | None
    updated_at: datetime | None


class RouteListResponse(BaseModel):
    items: list[RouteResponse]


class UpsertRouteRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=160)
    event_type: str = Field(..., min_length=1, max_length=128)
    channel: NotificationChannel
    min_severity: NotificationSeverity = NotificationSeverity.WARNING
    target_audiences: list[str] = Field(
        default_factory=lambda: [WILDCARD_AUDIENCE],
        max_length=50,
    )
    endpoint_url: str | None = Field(default=None, max_length=1024)
    secret_ref: str | None = Field(default=None, max_length=256)
    channel_config: JsonDict = Field(default_factory=dict)
    cooldown_seconds: int = Field(default=900, ge=0, le=86_400)
    non_suppressible: bool = False
    enabled: bool = True

    @field_validator("target_audiences")
    @classmethod
    def _validate_audience_lengths(cls, values: list[str]) -> list[str]:
        for item in values:
            if len(item) > 128:
                raise ValueError("Each target_audience entry must be at most 128 characters.")
        return values


class RetryDeliveryRequest(BaseModel):
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class RetryDeliveryResponse(BaseModel):
    delivery_id: str
    workflow_id: str
    audit_log_id: str


class SendTestRequest(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=128)
    severity: NotificationSeverity = NotificationSeverity.HIGH
    title: str = Field(default="Test Operational Alert", max_length=200)
    summary: str = Field(default="Operator-triggered test notification.", max_length=500)


class SendTestResponse(BaseModel):
    workflow_id: str
    audit_log_id: str


class PreferenceItemResponse(BaseModel):
    event_type: str
    channel: str
    enabled: bool
    updated_at: datetime | None


class PreferenceListResponse(BaseModel):
    items: list[PreferenceItemResponse]


class UpdatePreferenceRequest(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=128)
    channel: NotificationChannel
    enabled: bool


def _to_route_response(route: NotificationRoute) -> RouteResponse:
    return RouteResponse(
        id=route.id,
        name=route.name,
        event_type=route.event_type,
        channel=route.channel.value,
        min_severity=route.min_severity.value,
        target_audiences=list(route.target_audiences),
        endpoint_url=route.endpoint_url,
        secret_ref=route.secret_ref,
        has_secret_ref=bool(route.secret_ref),
        channel_config=route.channel_config,
        cooldown_seconds=route.cooldown_seconds,
        non_suppressible=route.non_suppressible,
        enabled=route.enabled,
        created_at=route.created_at,
        updated_at=route.updated_at,
    )


@router.get("/inbox", response_model=InboxListResponse)
async def list_inbox(
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="notifications")),
    ],
    severity: NotificationSeverity | None = None,
    category: AlertCategory | None = None,
    unread_only: bool = False,
    search: str | None = Query(default=None, max_length=128),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> InboxListResponse:
    use_case = ListNotificationInboxUseCase(inbox=_require_inbox(get_api_runtime(request)))
    res = await use_case.execute(
        ListOperatorInboxQuery(
            operator=operator,
            severity=severity,
            category=category,
            unread_only=unread_only,
            search=search,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return InboxListResponse(
        items=[
            InboxItemResponse(
                id=item.record.id,
                event_type=item.record.event_type,
                category=item.record.category.value,
                severity=item.record.severity.value,
                title=item.record.title,
                body=item.record.body,
                dedup_key=item.record.dedup_key,
                source_service=item.record.source_service,
                correlation_id=item.record.correlation_id,
                deep_link_path=item.record.deep_link_path,
                suppressed_count=item.record.suppressed_count,
                created_at=item.record.created_at,
                is_read=item.is_read,
                read_at=item.read_at,
                acknowledged_at=item.acknowledged_at,
            )
            for item in page.items
        ],
        total=page.total,
        unread_count=page.unread_count,
    )


@router.get("/unread-count", response_model=UnreadCountResponse)
async def get_unread_count(
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="notifications")),
    ],
) -> UnreadCountResponse:
    use_case = GetUnreadNotificationCountUseCase(inbox=_require_inbox(get_api_runtime(request)))
    res = await use_case.execute(operator)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return UnreadCountResponse(unread_count=res.unwrap())


@router.post("/read-all", response_model=UnreadCountResponse)
async def mark_all_read(
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="notifications")),
    ],
) -> UnreadCountResponse:
    use_case = MarkAllNotificationsReadUseCase(inbox=_require_inbox(get_api_runtime(request)))
    res = await use_case.execute(operator)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return UnreadCountResponse(unread_count=res.unwrap().unread_count)


@router.post("/{notification_id}/read", response_model=AckResponse)
async def mark_read(
    notification_id: str,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="notification",
                resource_id_param="notification_id",
            )
        ),
    ],
) -> AckResponse:
    use_case = MarkNotificationReadUseCase(inbox=_require_inbox(get_api_runtime(request)))
    res = await use_case.execute(
        MarkOperatorNotificationReadCommand(
            notification_id=notification_id,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return AckResponse(ok=True)


@router.post("/{notification_id}/acknowledge", response_model=AckResponse)
async def acknowledge_notification(
    notification_id: str,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="notification",
                resource_id_param="notification_id",
            )
        ),
    ],
) -> AckResponse:
    use_case = AcknowledgeNotificationUseCase(inbox=_require_inbox(get_api_runtime(request)))
    res = await use_case.execute(
        AcknowledgeOperatorNotificationCommand(
            notification_id=notification_id,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return AckResponse(ok=True)


@router.get("/deliveries", response_model=DeliveryListResponse)
async def list_deliveries(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER, resource_type="notification_deliveries"
            )
        ),
    ],
    status: DeliveryStatus | None = None,
    channel: NotificationChannel | None = None,
    notification_id: str | None = Query(default=None, max_length=128),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> DeliveryListResponse:
    use_case = ListNotificationDeliveriesUseCase(admin=_require_admin(get_api_runtime(request)))
    res = await use_case.execute(
        ListDeliveriesQuery(
            status=status,
            channel=channel,
            notification_id=notification_id,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return DeliveryListResponse(
        items=[
            DeliveryItemResponse(
                id=d.id,
                notification_id=d.notification_id,
                route_id=d.route_id,
                route_name=d.route_name,
                channel=d.channel.value,
                status=d.status.value,
                attempt_count=d.attempt_count,
                http_status=d.http_status,
                error_code=d.error_code,
                error_message=d.error_message,
                external_message_id=d.external_message_id,
                last_attempt_at=d.last_attempt_at,
                delivered_at=d.delivered_at,
                created_at=d.created_at,
            )
            for d in page.items
        ],
        total=page.total,
    )


@router.post(
    "/deliveries/{delivery_id}/retry",
    response_model=RetryDeliveryResponse,
    status_code=202,
)
async def retry_delivery(
    delivery_id: str,
    body: RetryDeliveryRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="notification_delivery",
                resource_id_param="delivery_id",
            )
        ),
    ],
) -> RetryDeliveryResponse:
    runtime = get_api_runtime(request)
    use_case = RetryNotificationDeliveryUseCase(
        admin=_require_admin(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        RetryOperatorDeliveryCommand(
            delivery_id=delivery_id,
            reason=body.reason,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return RetryDeliveryResponse(
        delivery_id=out.delivery_id,
        workflow_id=out.workflow_id,
        audit_log_id=out.audit_log_id,
    )


@router.get("/routes", response_model=RouteListResponse)
async def list_routes(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="notification_routes")
        ),
    ],
) -> RouteListResponse:
    use_case = ListNotificationRoutesUseCase(admin=_require_admin(get_api_runtime(request)))
    res = await use_case.execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return RouteListResponse(items=[_to_route_response(route) for route in res.unwrap()])


@router.post("/routes", response_model=RouteResponse, status_code=201)
async def create_route(
    body: UpsertRouteRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN, resource_type="notification_routes"
            )
        ),
    ],
) -> RouteResponse:
    runtime = get_api_runtime(request)
    use_case = CreateNotificationRouteUseCase(
        admin=_require_admin(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        CreateOperatorRouteCommand(
            name=body.name,
            event_type=body.event_type,
            channel=body.channel,
            min_severity=body.min_severity,
            target_audiences=tuple(body.target_audiences),
            endpoint_url=body.endpoint_url,
            secret_ref=body.secret_ref,
            channel_config=body.channel_config,
            cooldown_seconds=body.cooldown_seconds,
            non_suppressible=body.non_suppressible,
            enabled=body.enabled,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _to_route_response(res.unwrap())


@router.put("/routes/{route_id}", response_model=RouteResponse)
async def update_route(
    route_id: str,
    body: UpsertRouteRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type="notification_route",
                resource_id_param="route_id",
            )
        ),
    ],
) -> RouteResponse:
    runtime = get_api_runtime(request)
    use_case = UpdateNotificationRouteUseCase(
        admin=_require_admin(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        UpdateOperatorRouteCommand(
            route_id=route_id,
            name=body.name,
            event_type=body.event_type,
            channel=body.channel,
            min_severity=body.min_severity,
            target_audiences=tuple(body.target_audiences),
            endpoint_url=body.endpoint_url,
            secret_ref=body.secret_ref,
            channel_config=body.channel_config,
            cooldown_seconds=body.cooldown_seconds,
            non_suppressible=body.non_suppressible,
            enabled=body.enabled,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _to_route_response(res.unwrap())


@router.delete("/routes/{route_id}", response_model=DeleteRouteResponse)
async def delete_route(
    route_id: str,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type="notification_route",
                resource_id_param="route_id",
            )
        ),
    ],
) -> DeleteRouteResponse:
    runtime = get_api_runtime(request)
    use_case = DeleteNotificationRouteUseCase(
        admin=_require_admin(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(DeleteOperatorRouteCommand(route_id=route_id, operator=operator))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return DeleteRouteResponse(deleted=True)


@router.post("/test", response_model=SendTestResponse, status_code=202)
async def send_test_notification(
    body: SendTestRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN, resource_type="notification_test"
            )
        ),
    ],
) -> SendTestResponse:
    runtime = get_api_runtime(request)
    use_case = SendTestNotificationUseCase(
        admin=_require_admin(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        SendOperatorTestNotificationCommand(
            event_type=body.event_type,
            severity=body.severity,
            title=body.title,
            summary=body.summary,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return SendTestResponse(
        workflow_id=out.workflow_id,
        audit_log_id=out.audit_log_id,
    )


@router.get("/preferences", response_model=PreferenceListResponse)
async def list_preferences(
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER, resource_type="notification_preferences"
            )
        ),
    ],
) -> PreferenceListResponse:
    use_case = ListUserPreferencesUseCase(prefs=_require_prefs(get_api_runtime(request)))
    res = await use_case.execute(operator)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return PreferenceListResponse(
        items=[
            PreferenceItemResponse(
                event_type=p.event_type,
                channel=p.channel.value,
                enabled=p.enabled,
                updated_at=p.updated_at,
            )
            for p in res.unwrap()
        ]
    )


@router.put("/preferences", response_model=PreferenceItemResponse)
async def update_preference(
    body: UpdatePreferenceRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER, resource_type="notification_preferences"
            )
        ),
    ],
) -> PreferenceItemResponse:
    runtime = get_api_runtime(request)
    use_case = UpdateUserPreferenceUseCase(
        prefs=_require_prefs(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        UpdateOperatorPreferenceCommand(
            event_type=body.event_type,
            channel=body.channel,
            enabled=body.enabled,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    saved = res.unwrap()
    return PreferenceItemResponse(
        event_type=saved.event_type,
        channel=saved.channel.value,
        enabled=saved.enabled,
        updated_at=saved.updated_at,
    )
