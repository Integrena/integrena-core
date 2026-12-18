"""Explicit dot-notation SQLAlchemy repositories & Unit of Work for platform/notification."""

from __future__ import annotations

import contextlib
from collections.abc import Sequence
from datetime import UTC, datetime
from types import TracebackType

from sqlalchemy import (
    ColumnElement,
    String,
    and_,
    delete,
    exists,
    func,
    literal,
    or_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import array
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort
from notification.domain import (
    WILDCARD_AUDIENCE,
    AlertCategory,
    CooldownBucketOutcome,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationIdPrefix,
    NotificationInboxItem,
    NotificationRecord,
    NotificationRoute,
    NotificationSeverity,
    NotificationTemplate,
    UserNotificationPreference,
)
from notification.models import (
    NotificationCooldownBucketRecord,
    NotificationDeliveryRecord,
    NotificationInboxStateRecord,
    NotificationRecordOrm,
    NotificationRouteRecord,
    NotificationTemplateRecord,
    NotificationUserPreferenceRecord,
)
from notification.ports import NotificationUnitOfWorkPort
from seedwork import generate_id


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _route_to_domain(row: NotificationRouteRecord) -> NotificationRoute:
    return NotificationRoute(
        id=row.id,
        name=row.name,
        event_type=row.event_type,
        channel=NotificationChannel(row.channel),
        min_severity=NotificationSeverity(row.min_severity),
        target_audiences=tuple(row.target_audiences),
        endpoint_url=row.endpoint_url,
        secret_ref=row.secret_ref,
        channel_config=dict(row.channel_config_json),
        cooldown_seconds=row.cooldown_seconds,
        non_suppressible=row.non_suppressible,
        enabled=row.enabled,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _template_to_domain(row: NotificationTemplateRecord) -> NotificationTemplate:
    return NotificationTemplate(
        id=row.id,
        event_type=row.event_type,
        channel=NotificationChannel(row.channel),
        subject_template=row.subject_template,
        body_template=row.body_template,
        updated_at=row.updated_at,
    )


def _record_to_domain(row: NotificationRecordOrm) -> NotificationRecord:
    return NotificationRecord(
        id=row.id,
        event_type=row.event_type,
        category=AlertCategory(row.category),
        severity=NotificationSeverity(row.severity),
        title=row.title,
        body=row.body,
        dedup_key=row.dedup_key,
        idempotency_key=row.idempotency_key,
        source_service=row.source_service,
        correlation_id=row.correlation_id,
        deep_link_path=row.deep_link_path,
        payload=dict(row.payload_json),
        target_audiences=tuple(row.target_audiences),
        recipient_subject=row.recipient_subject,
        suppressed_count=row.suppressed_count,
        created_at=row.created_at,
        non_suppressible=row.non_suppressible,
    )


def _delivery_to_domain(row: NotificationDeliveryRecord) -> NotificationDelivery:
    return NotificationDelivery(
        id=row.id,
        notification_id=row.notification_id,
        route_id=row.route_id,
        route_name=row.route_name,
        channel=NotificationChannel(row.channel),
        status=DeliveryStatus(row.status),
        attempt_count=row.attempt_count,
        http_status=row.http_status,
        error_code=row.error_code,
        error_message=row.error_message,
        external_message_id=row.external_message_id,
        last_attempt_at=row.last_attempt_at,
        delivered_at=row.delivered_at,
        created_at=row.created_at,
        rendered_title=row.rendered_title,
        rendered_body=row.rendered_body,
    )


def _preference_to_domain(row: NotificationUserPreferenceRecord) -> UserNotificationPreference:
    return UserNotificationPreference(
        user_subject=row.user_subject,
        event_type=row.event_type,
        channel=NotificationChannel(row.channel),
        enabled=row.enabled,
        updated_at=row.updated_at,
    )


class SqlAlchemyNotificationRouteRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_enabled_for_event(self, event_type: str) -> tuple[NotificationRoute, ...]:
        stmt = (
            select(NotificationRouteRecord)
            .where(
                NotificationRouteRecord.event_type == event_type,
                NotificationRouteRecord.enabled.is_(True),
            )
            .order_by(NotificationRouteRecord.name.asc(), NotificationRouteRecord.id.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(_route_to_domain(r) for r in rows)

    async def list_all(self) -> tuple[NotificationRoute, ...]:
        stmt = select(NotificationRouteRecord).order_by(
            NotificationRouteRecord.event_type.asc(),
            NotificationRouteRecord.channel.asc(),
            NotificationRouteRecord.name.asc(),
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(_route_to_domain(r) for r in rows)

    async def get_by_id(self, route_id: str) -> NotificationRoute | None:
        row = await self._session.get(NotificationRouteRecord, route_id)
        return _route_to_domain(row) if row is not None else None

    async def upsert(self, route: NotificationRoute) -> NotificationRoute:
        now = route.updated_at or datetime.now(UTC)
        stmt = (
            pg_insert(NotificationRouteRecord)
            .values(
                id=route.id,
                name=route.name,
                event_type=route.event_type,
                channel=route.channel.value,
                min_severity=route.min_severity.value,
                target_audiences=list(route.target_audiences),
                endpoint_url=route.endpoint_url,
                secret_ref=route.secret_ref,
                channel_config_json=dict(route.channel_config),
                cooldown_seconds=route.cooldown_seconds,
                non_suppressible=route.non_suppressible,
                enabled=route.enabled,
                created_at=route.created_at or now,
                updated_at=now,
            )
            .on_conflict_do_update(
                constraint="pk_notification_routes",
                set_={
                    "name": route.name,
                    "event_type": route.event_type,
                    "channel": route.channel.value,
                    "min_severity": route.min_severity.value,
                    "target_audiences": list(route.target_audiences),
                    "endpoint_url": route.endpoint_url,
                    "secret_ref": route.secret_ref,
                    "channel_config_json": dict(route.channel_config),
                    "cooldown_seconds": route.cooldown_seconds,
                    "non_suppressible": route.non_suppressible,
                    "enabled": route.enabled,
                    "updated_at": now,
                },
            )
            .returning(NotificationRouteRecord)
        )
        row = (
            await self._session.execute(stmt, execution_options={"populate_existing": True})
        ).scalar_one()
        return _route_to_domain(row)

    async def delete(self, route_id: str) -> bool:
        stmt = (
            delete(NotificationRouteRecord)
            .where(NotificationRouteRecord.id == route_id)
            .returning(NotificationRouteRecord.id)
        )
        deleted_ids = (await self._session.execute(stmt)).scalars().all()
        await self._session.flush()
        return len(deleted_ids) > 0


class SqlAlchemyNotificationTemplateRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_template(
        self, event_type: str, channel: NotificationChannel
    ) -> NotificationTemplate | None:
        stmt = select(NotificationTemplateRecord).where(
            NotificationTemplateRecord.event_type == event_type,
            NotificationTemplateRecord.channel == channel.value,
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return _template_to_domain(row) if row is not None else None

    async def upsert(self, template: NotificationTemplate) -> NotificationTemplate:
        now = template.updated_at or datetime.now(UTC)
        stmt = (
            pg_insert(NotificationTemplateRecord)
            .values(
                id=template.id,
                event_type=template.event_type,
                channel=template.channel.value,
                subject_template=template.subject_template,
                body_template=template.body_template,
                updated_at=now,
            )
            .on_conflict_do_update(
                constraint="uq_notification_templates_event_channel",
                set_={
                    "subject_template": template.subject_template,
                    "body_template": template.body_template,
                    "updated_at": now,
                },
            )
            .returning(NotificationTemplateRecord)
        )
        row = (
            await self._session.execute(stmt, execution_options={"populate_existing": True})
        ).scalar_one()
        return _template_to_domain(row)


class SqlAlchemyNotificationCooldownRepository:
    """Atomic PostgreSQL ON CONFLICT cooldown bucket repository (zero burst TOCTOU race)."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def claim_or_suppress(
        self,
        *,
        route_id: str,
        dedup_key: str,
        bucket_epoch: int,
        candidate_notification_id: str,
        occurred_at: datetime,
    ) -> CooldownBucketOutcome:
        insert_stmt = pg_insert(NotificationCooldownBucketRecord).values(
            id=generate_id(NotificationIdPrefix.COOLDOWN_BUCKET.value),
            route_id=route_id,
            dedup_key=dedup_key,
            bucket_epoch=bucket_epoch,
            first_notification_id=candidate_notification_id,
            suppressed_count=0,
            updated_at=occurred_at,
        )
        upsert_stmt = insert_stmt.on_conflict_do_update(
            constraint="uq_notification_cooldown_buckets_key",
            set_={
                "suppressed_count": NotificationCooldownBucketRecord.suppressed_count + 1,
                "updated_at": occurred_at,
            },
        ).returning(
            NotificationCooldownBucketRecord.first_notification_id,
            NotificationCooldownBucketRecord.suppressed_count,
        )
        row = (await self._session.execute(upsert_stmt)).one()
        suppressed_count = int(row.suppressed_count)
        return CooldownBucketOutcome(
            is_fresh=suppressed_count == 0,
            first_notification_id=str(row.first_notification_id),
            suppressed_count=suppressed_count,
        )

    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int:
        subq = (
            select(NotificationCooldownBucketRecord.id)
            .where(NotificationCooldownBucketRecord.updated_at < cutoff)
            .limit(limit)
        )
        stmt = (
            delete(NotificationCooldownBucketRecord)
            .where(NotificationCooldownBucketRecord.id.in_(subq))
            .returning(NotificationCooldownBucketRecord.id)
        )
        deleted_rows = (await self._session.execute(stmt)).scalars().all()
        await self._session.flush()
        return len(deleted_rows)


def _build_audience_visibility_clause(
    *,
    user_subject: str,
    user_audiences: Sequence[str],
) -> ColumnElement[bool]:
    """Match records targeted to this operator/audiences that have an IN_APP delivery and aren't muted."""
    effective_audiences = sorted(
        {WILDCARD_AUDIENCE, *(a.strip() for a in user_audiences if a.strip())}
    )
    has_in_app_delivery = exists(
        select(literal(1)).where(
            NotificationDeliveryRecord.notification_id == NotificationRecordOrm.id,
            NotificationDeliveryRecord.channel == NotificationChannel.IN_APP.value,
        )
    )
    not_muted_by_preference = or_(
        NotificationRecordOrm.non_suppressible.is_(True),
        ~exists(
            select(literal(1)).where(
                NotificationUserPreferenceRecord.user_subject == user_subject,
                NotificationUserPreferenceRecord.event_type == NotificationRecordOrm.event_type,
                NotificationUserPreferenceRecord.channel == NotificationChannel.IN_APP.value,
                NotificationUserPreferenceRecord.enabled.is_(False),
            )
        ),
    )
    return and_(
        has_in_app_delivery,
        not_muted_by_preference,
        or_(
            NotificationRecordOrm.recipient_subject == user_subject,
            and_(
                NotificationRecordOrm.recipient_subject.is_(None),
                NotificationRecordOrm.target_audiences.has_any(
                    array(effective_audiences, type_=String)
                ),
            ),
        ),
    )


class SqlAlchemyNotificationRecordRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, notification_id: str) -> NotificationRecord | None:
        row = await self._session.get(NotificationRecordOrm, notification_id)
        return _record_to_domain(row) if row is not None else None

    async def get_by_idempotency_key(self, idempotency_key: str) -> NotificationRecord | None:
        stmt = select(NotificationRecordOrm).where(
            NotificationRecordOrm.idempotency_key == idempotency_key
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return _record_to_domain(row) if row is not None else None

    async def insert(self, record: NotificationRecord) -> NotificationRecord:
        row = NotificationRecordOrm(
            id=record.id,
            event_type=record.event_type,
            category=record.category.value,
            severity=record.severity.value,
            title=record.title,
            body=record.body,
            dedup_key=record.dedup_key,
            idempotency_key=record.idempotency_key,
            source_service=record.source_service,
            correlation_id=record.correlation_id,
            deep_link_path=record.deep_link_path,
            payload_json=dict(record.payload),
            target_audiences=list(record.target_audiences),
            recipient_subject=record.recipient_subject,
            suppressed_count=record.suppressed_count,
            non_suppressible=record.non_suppressible,
            created_at=record.created_at,
        )
        self._session.add(row)
        await self._session.flush()
        return _record_to_domain(row)

    async def insert_if_absent(self, record: NotificationRecord) -> tuple[bool, NotificationRecord]:
        stmt = (
            pg_insert(NotificationRecordOrm)
            .values(
                id=record.id,
                event_type=record.event_type,
                category=record.category.value,
                severity=record.severity.value,
                title=record.title,
                body=record.body,
                dedup_key=record.dedup_key,
                idempotency_key=record.idempotency_key,
                source_service=record.source_service,
                correlation_id=record.correlation_id,
                deep_link_path=record.deep_link_path,
                payload_json=dict(record.payload),
                target_audiences=list(record.target_audiences),
                recipient_subject=record.recipient_subject,
                suppressed_count=record.suppressed_count,
                non_suppressible=record.non_suppressible,
                created_at=record.created_at,
            )
            .on_conflict_do_nothing(constraint="uq_notification_records_idempotency_key")
            .returning(NotificationRecordOrm)
        )
        inserted = (
            await self._session.execute(stmt, execution_options={"populate_existing": True})
        ).scalar_one_or_none()
        if inserted is not None:
            return True, _record_to_domain(inserted)
        existing = await self.get_by_idempotency_key(record.idempotency_key)
        if existing is not None:
            return False, existing
        return False, record

    async def increment_suppressed_count(self, notification_id: str, delta: int = 1) -> None:
        stmt = (
            update(NotificationRecordOrm)
            .where(NotificationRecordOrm.id == notification_id)
            .values(suppressed_count=NotificationRecordOrm.suppressed_count + delta)
        )
        await self._session.execute(stmt)
        await self._session.flush()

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
    ) -> tuple[tuple[NotificationInboxItem, ...], int]:
        vis_cond = _build_audience_visibility_clause(
            user_subject=user_subject,
            user_audiences=user_audiences,
        )
        join_cond = and_(
            NotificationInboxStateRecord.notification_id == NotificationRecordOrm.id,
            NotificationInboxStateRecord.user_subject == user_subject,
        )
        filters = [vis_cond, NotificationInboxStateRecord.dismissed_at.is_(None)]
        if severity is not None:
            filters.append(NotificationRecordOrm.severity == severity.value)
        if category is not None:
            filters.append(NotificationRecordOrm.category == category.value)
        if unread_only:
            filters.append(NotificationInboxStateRecord.read_at.is_(None))
        if search and search.strip():
            escaped = f"%{_escape_like(search.strip())}%"
            filters.append(
                or_(
                    NotificationRecordOrm.title.ilike(escaped, escape="\\"),
                    NotificationRecordOrm.body.ilike(escaped, escape="\\"),
                    NotificationRecordOrm.event_type.ilike(escaped, escape="\\"),
                    NotificationRecordOrm.correlation_id.ilike(escaped, escape="\\"),
                )
            )

        count_stmt = (
            select(func.count(NotificationRecordOrm.id))
            .select_from(NotificationRecordOrm)
            .outerjoin(NotificationInboxStateRecord, join_cond)
            .where(*filters)
        )
        total = int((await self._session.execute(count_stmt)).scalar_one())

        rows_stmt = (
            select(NotificationRecordOrm, NotificationInboxStateRecord)
            .outerjoin(NotificationInboxStateRecord, join_cond)
            .where(*filters)
            .order_by(NotificationRecordOrm.created_at.desc(), NotificationRecordOrm.id.desc())
            .limit(limit)
            .offset(offset)
        )
        rows = (await self._session.execute(rows_stmt)).all()
        items = tuple(
            NotificationInboxItem(
                record=_record_to_domain(rec),
                is_read=state is not None and state.read_at is not None,
                read_at=state.read_at if state is not None else None,
                acknowledged_at=state.acknowledged_at if state is not None else None,
                dismissed_at=state.dismissed_at if state is not None else None,
            )
            for rec, state in rows
        )
        return items, total

    async def count_unread(
        self,
        *,
        user_subject: str,
        user_audiences: Sequence[str],
    ) -> int:
        vis_cond = _build_audience_visibility_clause(
            user_subject=user_subject,
            user_audiences=user_audiences,
        )
        join_cond = and_(
            NotificationInboxStateRecord.notification_id == NotificationRecordOrm.id,
            NotificationInboxStateRecord.user_subject == user_subject,
        )
        stmt = (
            select(func.count(NotificationRecordOrm.id))
            .select_from(NotificationRecordOrm)
            .outerjoin(NotificationInboxStateRecord, join_cond)
            .where(
                vis_cond,
                NotificationInboxStateRecord.dismissed_at.is_(None),
                NotificationInboxStateRecord.read_at.is_(None),
            )
        )
        return int((await self._session.execute(stmt)).scalar_one())

    async def _is_visible_to_user(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
    ) -> bool:
        vis_cond = _build_audience_visibility_clause(
            user_subject=user_subject,
            user_audiences=user_audiences,
        )
        stmt = (
            select(NotificationRecordOrm.id)
            .where(NotificationRecordOrm.id == notification_id, vis_cond)
            .limit(1)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def mark_read(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        read_at: datetime,
    ) -> bool:
        visible = await self._is_visible_to_user(
            notification_id=notification_id,
            user_subject=user_subject,
            user_audiences=user_audiences,
        )
        if not visible:
            return False
        stmt = (
            pg_insert(NotificationInboxStateRecord)
            .values(
                id=generate_id(NotificationIdPrefix.INBOX_STATE.value),
                notification_id=notification_id,
                user_subject=user_subject,
                read_at=read_at,
            )
            .on_conflict_do_update(
                constraint="uq_notification_inbox_states_key",
                set_={"read_at": func.coalesce(NotificationInboxStateRecord.read_at, read_at)},
            )
        )
        await self._session.execute(stmt)
        await self._session.flush()
        return True

    async def mark_all_read(
        self,
        *,
        user_subject: str,
        user_audiences: Sequence[str],
        read_at: datetime,
    ) -> int:
        # H4: Set-based PostgreSQL INSERT ... SELECT ... ON CONFLICT with O(1) bind params.
        vis_cond = _build_audience_visibility_clause(
            user_subject=user_subject,
            user_audiences=user_audiences,
        )
        join_cond = and_(
            NotificationInboxStateRecord.notification_id == NotificationRecordOrm.id,
            NotificationInboxStateRecord.user_subject == user_subject,
        )
        unread_select = (
            select(
                NotificationRecordOrm.id,
                literal(user_subject, type_=String).label("user_subject"),
                literal(read_at).label("read_at"),
            )
            .select_from(NotificationRecordOrm)
            .outerjoin(NotificationInboxStateRecord, join_cond)
            .where(
                vis_cond,
                NotificationInboxStateRecord.dismissed_at.is_(None),
                NotificationInboxStateRecord.read_at.is_(None),
            )
        )
        stmt = (
            pg_insert(NotificationInboxStateRecord)
            .from_select(["notification_id", "user_subject", "read_at"], unread_select)
            .on_conflict_do_update(
                constraint="uq_notification_inbox_states_key",
                set_={"read_at": func.coalesce(NotificationInboxStateRecord.read_at, read_at)},
            )
            .returning(NotificationInboxStateRecord.notification_id)
        )
        marked_ids = (await self._session.execute(stmt)).scalars().all()
        await self._session.flush()
        return len(marked_ids)

    async def acknowledge(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        acknowledged_at: datetime,
    ) -> bool:
        visible = await self._is_visible_to_user(
            notification_id=notification_id,
            user_subject=user_subject,
            user_audiences=user_audiences,
        )
        if not visible:
            return False
        stmt = (
            pg_insert(NotificationInboxStateRecord)
            .values(
                id=generate_id(NotificationIdPrefix.INBOX_STATE.value),
                notification_id=notification_id,
                user_subject=user_subject,
                read_at=acknowledged_at,
                acknowledged_at=acknowledged_at,
            )
            .on_conflict_do_update(
                constraint="uq_notification_inbox_states_key",
                set_={
                    "read_at": func.coalesce(NotificationInboxStateRecord.read_at, acknowledged_at),
                    "acknowledged_at": acknowledged_at,
                },
            )
        )
        await self._session.execute(stmt)
        await self._session.flush()
        return True

    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int:
        subq = (
            select(NotificationRecordOrm.id)
            .where(NotificationRecordOrm.created_at < cutoff)
            .limit(limit)
        )
        stmt = (
            delete(NotificationRecordOrm)
            .where(NotificationRecordOrm.id.in_(subq))
            .returning(NotificationRecordOrm.id)
        )
        deleted_ids = (await self._session.execute(stmt)).scalars().all()
        await self._session.flush()
        return len(deleted_ids)


class SqlAlchemyNotificationDeliveryRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, delivery_id: str) -> NotificationDelivery | None:
        row = await self._session.get(NotificationDeliveryRecord, delivery_id)
        return _delivery_to_domain(row) if row is not None else None

    async def insert(self, delivery: NotificationDelivery) -> NotificationDelivery:
        row = NotificationDeliveryRecord(
            id=delivery.id,
            notification_id=delivery.notification_id,
            route_id=delivery.route_id,
            route_name=delivery.route_name,
            channel=delivery.channel.value,
            status=delivery.status.value,
            attempt_count=delivery.attempt_count,
            http_status=delivery.http_status,
            error_code=delivery.error_code,
            error_message=delivery.error_message,
            external_message_id=delivery.external_message_id,
            rendered_title=delivery.rendered_title,
            rendered_body=delivery.rendered_body,
            last_attempt_at=delivery.last_attempt_at,
            delivered_at=delivery.delivered_at,
            created_at=delivery.created_at,
        )
        self._session.add(row)
        await self._session.flush()
        return _delivery_to_domain(row)

    async def list_deliveries(
        self,
        *,
        status: DeliveryStatus | None = None,
        channel: NotificationChannel | None = None,
        notification_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[NotificationDelivery, ...], int]:
        filters = []
        if status is not None:
            filters.append(NotificationDeliveryRecord.status == status.value)
        if channel is not None:
            filters.append(NotificationDeliveryRecord.channel == channel.value)
        if notification_id is not None:
            filters.append(NotificationDeliveryRecord.notification_id == notification_id)

        count_stmt = select(func.count(NotificationDeliveryRecord.id)).where(*filters)
        total = int((await self._session.execute(count_stmt)).scalar_one())

        rows_stmt = (
            select(NotificationDeliveryRecord)
            .where(*filters)
            .order_by(
                NotificationDeliveryRecord.created_at.desc(),
                NotificationDeliveryRecord.id.desc(),
            )
            .limit(limit)
            .offset(offset)
        )
        rows = (await self._session.execute(rows_stmt)).scalars().all()
        return tuple(_delivery_to_domain(r) for r in rows), total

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
    ) -> NotificationDelivery | None:
        # M4: Atomic SQL UPDATE incrementing attempt_count without lost-update race.
        values: dict[str, object] = {
            "status": status.value,
            "attempt_count": NotificationDeliveryRecord.attempt_count + 1,
            "http_status": http_status,
            "error_code": error_code,
            "error_message": error_message,
            "external_message_id": external_message_id,
            "last_attempt_at": attempted_at,
        }
        if status is DeliveryStatus.DELIVERED:
            values["delivered_at"] = attempted_at
        stmt = (
            update(NotificationDeliveryRecord)
            .where(
                NotificationDeliveryRecord.id == delivery_id,
                NotificationDeliveryRecord.status != DeliveryStatus.DELIVERED.value,
            )
            .values(**values)
            .returning(NotificationDeliveryRecord)
        )
        row = (
            await self._session.execute(stmt, execution_options={"populate_existing": True})
        ).scalar_one_or_none()
        await self._session.flush()
        return _delivery_to_domain(row) if row is not None else None


class SqlAlchemyUserNotificationPreferenceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_preference(
        self,
        *,
        user_subject: str,
        event_type: str,
        channel: NotificationChannel,
    ) -> UserNotificationPreference | None:
        stmt = select(NotificationUserPreferenceRecord).where(
            NotificationUserPreferenceRecord.user_subject == user_subject,
            NotificationUserPreferenceRecord.event_type == event_type,
            NotificationUserPreferenceRecord.channel == channel.value,
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return _preference_to_domain(row) if row is not None else None

    async def list_for_user(self, user_subject: str) -> tuple[UserNotificationPreference, ...]:
        stmt = (
            select(NotificationUserPreferenceRecord)
            .where(NotificationUserPreferenceRecord.user_subject == user_subject)
            .order_by(
                NotificationUserPreferenceRecord.event_type.asc(),
                NotificationUserPreferenceRecord.channel.asc(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(_preference_to_domain(r) for r in rows)

    async def upsert(self, preference: UserNotificationPreference) -> UserNotificationPreference:
        now = preference.updated_at or datetime.now(UTC)
        stmt = (
            pg_insert(NotificationUserPreferenceRecord)
            .values(
                id=generate_id(NotificationIdPrefix.PREFERENCE.value),
                user_subject=preference.user_subject,
                event_type=preference.event_type,
                channel=preference.channel.value,
                enabled=preference.enabled,
                updated_at=now,
            )
            .on_conflict_do_update(
                constraint="uq_notification_user_prefs_key",
                set_={"enabled": preference.enabled, "updated_at": now},
            )
            .returning(NotificationUserPreferenceRecord)
        )
        row = (
            await self._session.execute(stmt, execution_options={"populate_existing": True})
        ).scalar_one()
        return _preference_to_domain(row)


class SqlAlchemyNotificationUnitOfWork:
    """Async Unit of Work owning a single PostgreSQL AsyncSession across notification repos."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider
        self._exit_stack: contextlib.AsyncExitStack | None = None
        self._session: AsyncSession | None = None
        self._routes: SqlAlchemyNotificationRouteRepository | None = None
        self._templates: SqlAlchemyNotificationTemplateRepository | None = None
        self._cooldowns: SqlAlchemyNotificationCooldownRepository | None = None
        self._records: SqlAlchemyNotificationRecordRepository | None = None
        self._deliveries: SqlAlchemyNotificationDeliveryRepository | None = None
        self._preferences: SqlAlchemyUserNotificationPreferenceRepository | None = None

    @property
    def routes(self) -> SqlAlchemyNotificationRouteRepository:
        if self._routes is None:
            raise RuntimeError(
                "UnitOfWork must be entered via 'async with' before accessing routes"
            )
        return self._routes

    @property
    def templates(self) -> SqlAlchemyNotificationTemplateRepository:
        if self._templates is None:
            raise RuntimeError(
                "UnitOfWork must be entered via 'async with' before accessing templates"
            )
        return self._templates

    @property
    def cooldowns(self) -> SqlAlchemyNotificationCooldownRepository:
        if self._cooldowns is None:
            raise RuntimeError(
                "UnitOfWork must be entered via 'async with' before accessing cooldowns"
            )
        return self._cooldowns

    @property
    def records(self) -> SqlAlchemyNotificationRecordRepository:
        if self._records is None:
            raise RuntimeError(
                "UnitOfWork must be entered via 'async with' before accessing records"
            )
        return self._records

    @property
    def deliveries(self) -> SqlAlchemyNotificationDeliveryRepository:
        if self._deliveries is None:
            raise RuntimeError(
                "UnitOfWork must be entered via 'async with' before accessing deliveries"
            )
        return self._deliveries

    @property
    def preferences(self) -> SqlAlchemyUserNotificationPreferenceRepository:
        if self._preferences is None:
            raise RuntimeError(
                "UnitOfWork must be entered via 'async with' before accessing preferences"
            )
        return self._preferences

    async def __aenter__(self) -> NotificationUnitOfWorkPort:
        stack = contextlib.AsyncExitStack()
        session = await stack.enter_async_context(self._db_provider.session())
        self._exit_stack = stack
        self._session = session
        self._routes = SqlAlchemyNotificationRouteRepository(session)
        self._templates = SqlAlchemyNotificationTemplateRepository(session)
        self._cooldowns = SqlAlchemyNotificationCooldownRepository(session)
        self._records = SqlAlchemyNotificationRecordRepository(session)
        self._deliveries = SqlAlchemyNotificationDeliveryRepository(session)
        self._preferences = SqlAlchemyUserNotificationPreferenceRepository(session)
        return self

    def _clear_repositories(self) -> None:
        self._routes = None
        self._templates = None
        self._cooldowns = None
        self._records = None
        self._deliveries = None
        self._preferences = None

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        session = self._session
        stack = self._exit_stack
        self._session = None
        self._exit_stack = None
        self._clear_repositories()
        if session is None:
            return
        try:
            if exc_type is not None or session.in_transaction():
                await session.rollback()
        finally:
            if stack is not None:
                await stack.__aexit__(exc_type, exc_val, exc_tb)

    async def commit(self) -> None:
        if self._session is None:
            raise RuntimeError("UnitOfWork must be active before commit()")
        try:
            await self._session.commit()
        finally:
            self._clear_repositories()

    async def rollback(self) -> None:
        if self._session is None:
            raise RuntimeError("UnitOfWork must be active before rollback()")
        try:
            await self._session.rollback()
        finally:
            self._clear_repositories()
