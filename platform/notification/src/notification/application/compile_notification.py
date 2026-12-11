"""Stage 2 Notification Compiler use case with atomic storm cooldown deduplication."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

import structlog

from notification.domain import (
    DEFAULT_BODY_TEMPLATE,
    DEFAULT_SUBJECT_TEMPLATE,
    AlertCategory,
    CompileNotificationResult,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationIdPrefix,
    NotificationRecord,
    NotificationRoute,
    NotificationSeverity,
    compute_cooldown_bucket_epoch,
    meets_minimum_severity,
)
from notification.ports import NotificationUnitOfWorkPort, TemplateRendererPort
from seedwork import DomainError, JsonDict, Result, generate_id

logger = structlog.get_logger(__name__)

_MAX_TITLE_LENGTH = 256


@dataclass(frozen=True)
class CompileNotificationCommand:
    """Co-located CQRS command for Stage 2 compilation of an operational alert."""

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


class CompileNotificationUseCase:
    """Compile a notification event into immutable records and per-channel deliveries."""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], NotificationUnitOfWorkPort],
        renderer: TemplateRendererPort,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._renderer = renderer
        self._clock = clock or (lambda: datetime.now(UTC))

    async def execute(
        self, command: CompileNotificationCommand
    ) -> Result[CompileNotificationResult, DomainError]:
        now = self._clock()
        async with self._uow_factory() as uow:
            existing = await uow.records.get_by_idempotency_key(command.idempotency_key)
            if existing is not None:
                deliveries, _ = await uow.deliveries.list_deliveries(
                    notification_id=existing.id,
                    limit=100,
                    offset=0,
                )
                pending_ids = tuple(d.id for d in deliveries if d.status is DeliveryStatus.PENDING)
                in_app_done = any(
                    d.channel is NotificationChannel.IN_APP and d.status is DeliveryStatus.DELIVERED
                    for d in deliveries
                )
                return Result.ok(
                    CompileNotificationResult(
                        notification_id=existing.id,
                        pending_delivery_ids=pending_ids,
                        in_app_delivered=in_app_done,
                        suppressed_route_count=0,
                        matched_route_count=len(deliveries),
                    )
                )

            all_routes = await uow.routes.list_enabled_for_event(command.event_type)
            matched_routes = tuple(
                route
                for route in all_routes
                if meets_minimum_severity(command.severity, route.min_severity)
            )
            if not matched_routes:
                logger.info(
                    "notification_compile_no_matching_routes",
                    event_type=command.event_type,
                    severity=command.severity.value,
                )
                return Result.ok(
                    CompileNotificationResult(
                        notification_id=None,
                        pending_delivery_ids=(),
                        in_app_delivered=False,
                        suppressed_route_count=0,
                        matched_route_count=0,
                    )
                )

            candidate_notification_id = generate_id(NotificationIdPrefix.NOTIFICATION.value)
            active_routes: list[NotificationRoute] = []
            suppressed_count = 0
            suppressed_parent_ids: set[str] = set()

            for route in matched_routes:
                if command.recipient_subject and not route.non_suppressible:
                    pref = await uow.preferences.get_preference(
                        user_subject=command.recipient_subject,
                        event_type=command.event_type,
                        channel=route.channel,
                    )
                    if pref is not None and not pref.enabled:
                        suppressed_count += 1
                        continue

                if route.cooldown_seconds > 0:
                    bucket_epoch = compute_cooldown_bucket_epoch(now, route.cooldown_seconds)
                    bucket_res = await uow.cooldowns.claim_or_suppress(
                        route_id=route.id,
                        dedup_key=command.dedup_key,
                        bucket_epoch=bucket_epoch,
                        candidate_notification_id=candidate_notification_id,
                        occurred_at=now,
                    )
                    if not bucket_res.is_fresh:
                        suppressed_count += 1
                        suppressed_parent_ids.add(bucket_res.first_notification_id)
                        continue

                active_routes.append(route)

            for parent_id in suppressed_parent_ids:
                await uow.records.increment_suppressed_count(parent_id, delta=1)

            if not active_routes:
                await uow.commit()
                logger.info(
                    "notification_compile_all_routes_suppressed",
                    event_type=command.event_type,
                    dedup_key=command.dedup_key,
                    suppressed_route_count=suppressed_count,
                )
                return Result.ok(
                    CompileNotificationResult(
                        notification_id=None,
                        pending_delivery_ids=(),
                        in_app_delivered=False,
                        suppressed_route_count=suppressed_count,
                        matched_route_count=len(matched_routes),
                    )
                )

            # C3: Scrub payload, title, and summary BEFORE rendering and PostgreSQL persistence.
            scrubbed_payload = self._renderer.scrub_payload(dict(command.payload))
            scrubbed_title_fallback = self._renderer.scrub_text(command.title)
            scrubbed_summary_fallback = self._renderer.scrub_text(command.summary)
            render_context: JsonDict = {
                **scrubbed_payload,
                "event_type": command.event_type,
                "category": command.category.value,
                "severity": command.severity.value,
                "title": scrubbed_title_fallback,
                "summary": scrubbed_summary_fallback,
                "source_service": command.source_service,
                "correlation_id": command.correlation_id or "",
            }

            # H9: Render per-channel templates (IN_APP/default for record, channel-specific per delivery).
            rendered_by_channel: dict[NotificationChannel, tuple[str, str]] = {}
            channels_to_render: set[NotificationChannel] = {
                route.channel for route in active_routes
            }
            channels_to_render.add(NotificationChannel.IN_APP)

            for ch in sorted(channels_to_render, key=lambda c: c.value):
                tmpl = await uow.templates.get_template(command.event_type, ch)
                subject_tmpl = (
                    tmpl.subject_template if tmpl is not None else DEFAULT_SUBJECT_TEMPLATE
                )
                body_tmpl = tmpl.body_template if tmpl is not None else DEFAULT_BODY_TEMPLATE
                rendered_title_res = self._renderer.render(subject_tmpl, render_context)
                if rendered_title_res.is_err:
                    await uow.rollback()
                    return Result.fail(rendered_title_res.unwrap_err())
                rendered_body_res = self._renderer.render(body_tmpl, render_context)
                if rendered_body_res.is_err:
                    await uow.rollback()
                    return Result.fail(rendered_body_res.unwrap_err())
                raw_rendered_title = rendered_title_res.unwrap().strip() or scrubbed_title_fallback
                rendered_by_channel[ch] = (
                    raw_rendered_title[:_MAX_TITLE_LENGTH],
                    rendered_body_res.unwrap().strip() or scrubbed_summary_fallback,
                )

            primary_channel = (
                NotificationChannel.IN_APP
                if any(r.channel is NotificationChannel.IN_APP for r in active_routes)
                else active_routes[0].channel
            )
            record_title, record_body = rendered_by_channel[primary_channel]

            # H3: Populate target_audiences & non_suppressible strictly from active IN_APP routes
            # so external-only routes never leak alerts into the In-App Inbox.
            in_app_routes = [r for r in active_routes if r.channel is NotificationChannel.IN_APP]
            in_app_audiences: set[str] = set()
            for route in in_app_routes:
                in_app_audiences.update(route.target_audiences)
            record_non_suppressible = any(r.non_suppressible for r in in_app_routes)

            record = NotificationRecord(
                id=candidate_notification_id,
                event_type=command.event_type,
                category=command.category,
                severity=command.severity,
                title=record_title,
                body=record_body,
                dedup_key=command.dedup_key,
                idempotency_key=command.idempotency_key,
                source_service=command.source_service,
                correlation_id=command.correlation_id,
                deep_link_path=command.deep_link_path,
                payload=scrubbed_payload,
                target_audiences=tuple(sorted(in_app_audiences)),
                recipient_subject=command.recipient_subject,
                suppressed_count=0,
                created_at=now,
                non_suppressible=record_non_suppressible,
            )
            created, persisted_record = await uow.records.insert_if_absent(record)
            if not created:
                await uow.rollback()
                existing_deliveries, _ = await uow.deliveries.list_deliveries(
                    notification_id=persisted_record.id,
                    limit=100,
                    offset=0,
                )
                replay_pending = tuple(
                    d.id for d in existing_deliveries if d.status is DeliveryStatus.PENDING
                )
                replay_in_app = any(
                    d.channel is NotificationChannel.IN_APP and d.status is DeliveryStatus.DELIVERED
                    for d in existing_deliveries
                )
                return Result.ok(
                    CompileNotificationResult(
                        notification_id=persisted_record.id,
                        pending_delivery_ids=replay_pending,
                        in_app_delivered=replay_in_app,
                        suppressed_route_count=0,
                        matched_route_count=len(existing_deliveries),
                    )
                )

            pending_delivery_ids: list[str] = []
            in_app_delivered = False

            for route in active_routes:
                delivery_id = generate_id(NotificationIdPrefix.DELIVERY.value)
                is_in_app = route.channel is NotificationChannel.IN_APP
                ch_title, ch_body = rendered_by_channel[route.channel]
                delivery = NotificationDelivery(
                    id=delivery_id,
                    notification_id=record.id,
                    route_id=route.id,
                    route_name=route.name,
                    channel=route.channel,
                    status=DeliveryStatus.DELIVERED if is_in_app else DeliveryStatus.PENDING,
                    attempt_count=1 if is_in_app else 0,
                    http_status=None,
                    error_code=None,
                    error_message=None,
                    external_message_id=None,
                    last_attempt_at=now if is_in_app else None,
                    delivered_at=now if is_in_app else None,
                    created_at=now,
                    rendered_title=ch_title,
                    rendered_body=ch_body,
                )
                await uow.deliveries.insert(delivery)
                if is_in_app:
                    in_app_delivered = True
                else:
                    pending_delivery_ids.append(delivery_id)

            await uow.commit()
            logger.info(
                "notification_compile_succeeded",
                notification_id=record.id,
                event_type=command.event_type,
                severity=command.severity.value,
                pending_external_count=len(pending_delivery_ids),
                in_app_delivered=in_app_delivered,
                suppressed_route_count=suppressed_count,
            )
            return Result.ok(
                CompileNotificationResult(
                    notification_id=record.id,
                    pending_delivery_ids=tuple(pending_delivery_ids),
                    in_app_delivered=in_app_delivered,
                    suppressed_route_count=suppressed_count,
                    matched_route_count=len(matched_routes),
                )
            )
