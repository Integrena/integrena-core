"""SQLAlchemy Data Mapper adapter for Control Plane webhook ingress directory."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

import structlog
from sqlalchemy import delete, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import SQLAlchemyError

from database import SessionProviderPort, intercept_db_errors
from database.exceptions import DuplicateEntityError
from security import scrub_string_value
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    require_aware_utc,
)
from sharding.adapters.models import ControlWebhookIngressDirectoryRecord
from webhooks import WebhookIngressDirectoryPort, WebhookTenantBindingDto

logger = structlog.get_logger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _webhook_binding_to_dto(
    record: ControlWebhookIngressDirectoryRecord,
) -> WebhookTenantBindingDto:
    return WebhookTenantBindingDto(
        endpoint_slug=record.endpoint_slug,
        tenant_id=record.tenant_id,
        app_slug=record.app_slug,
        is_active=record.is_active,
    )


class SqlAlchemyWebhookIngressDirectory(WebhookIngressDirectoryPort):
    """Control Plane directory reserving globally unique ``/api/v1/ingress/{slug}`` ownership."""

    def __init__(
        self,
        *,
        control_plane_db: SessionProviderPort,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._db = control_plane_db
        self._clock = clock

    async def resolve_slug(
        self, endpoint_slug: str
    ) -> Result[WebhookTenantBindingDto | None, DomainError]:
        clean_slug = endpoint_slug.strip()
        if not clean_slug:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_SLUG",
                    message="Webhook endpoint_slug must be non-empty.",
                    remediation_hint="Provide a non-empty endpoint_slug.",
                )
            )
        try:
            async with self._db.session() as session:
                stmt = select(ControlWebhookIngressDirectoryRecord).where(
                    ControlWebhookIngressDirectoryRecord.endpoint_slug == clean_slug
                )
                row = (await session.execute(stmt)).scalar_one_or_none()
                return Result.ok(_webhook_binding_to_dto(row) if row is not None else None)
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            logger.exception(
                "webhook_directory_resolve_failed",
                endpoint_slug=clean_slug,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="WEBHOOK_DIRECTORY_UNAVAILABLE",
                    message="Unable to resolve webhook ingress slug from Control Plane.",
                    remediation_hint="Verify Control Plane database health and retry.",
                )
            )

    async def reserve_slug(
        self,
        *,
        endpoint_slug: str,
        tenant_id: str,
        app_slug: str,
        is_active: bool = True,
    ) -> Result[WebhookTenantBindingDto, DomainError]:
        clean_slug = endpoint_slug.strip()
        clean_tid = tenant_id.strip()
        clean_app = app_slug.strip().lower()
        if not clean_slug or not clean_tid or not clean_app:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_DIRECTORY_BINDING",
                    message="endpoint_slug, tenant_id, and app_slug must be non-empty.",
                    remediation_hint="Provide valid webhook ingress slug and tenant scope.",
                )
            )
        now = self._clock()
        tz_err = require_aware_utc(now, field_name="clock()")
        if tz_err is not None:
            return Result.fail(tz_err)
        try:
            async with self._db.session() as session, session.begin():
                existing = (
                    await session.execute(
                        select(ControlWebhookIngressDirectoryRecord).where(
                            ControlWebhookIngressDirectoryRecord.endpoint_slug == clean_slug
                        )
                    )
                ).scalar_one_or_none()
                if existing is not None:
                    if existing.tenant_id == clean_tid:
                        existing.is_active = is_active
                        existing.updated_at_utc = now
                        await session.flush()
                        return Result.ok(_webhook_binding_to_dto(existing))
                    return Result.fail(
                        ConflictError(
                            code="WEBHOOK_SLUG_ALREADY_RESERVED",
                            message=f"Webhook slug '{clean_slug}' is already reserved.",
                            remediation_hint="Choose a unique endpoint_slug.",
                        )
                    )
                record = ControlWebhookIngressDirectoryRecord(
                    endpoint_slug=clean_slug,
                    tenant_id=clean_tid,
                    app_slug=clean_app,
                    is_active=is_active,
                    created_at_utc=now,
                    updated_at_utc=now,
                )
                session.add(record)
                try:
                    async with intercept_db_errors():
                        await session.flush()
                except DuplicateEntityError:
                    return Result.fail(
                        ConflictError(
                            code="WEBHOOK_SLUG_ALREADY_RESERVED",
                            message=f"Webhook slug '{clean_slug}' is already reserved.",
                            remediation_hint="Choose a unique endpoint_slug.",
                        )
                    )
                return Result.ok(_webhook_binding_to_dto(record))
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            logger.exception(
                "webhook_directory_reserve_failed",
                endpoint_slug=clean_slug,
                tenant_id=clean_tid,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="WEBHOOK_DIRECTORY_UNAVAILABLE",
                    message="Unable to reserve webhook ingress slug in Control Plane.",
                    remediation_hint="Verify Control Plane database health and retry.",
                )
            )

    async def set_slug_active(
        self,
        *,
        endpoint_slug: str,
        tenant_id: str,
        is_active: bool,
    ) -> Result[bool, DomainError]:
        clean_slug = endpoint_slug.strip()
        clean_tid = tenant_id.strip()
        now = self._clock()
        tz_err = require_aware_utc(now, field_name="clock()")
        if tz_err is not None:
            return Result.fail(tz_err)
        try:
            async with self._db.transaction() as session:
                stmt = (
                    update(ControlWebhookIngressDirectoryRecord)
                    .where(
                        ControlWebhookIngressDirectoryRecord.endpoint_slug == clean_slug,
                        ControlWebhookIngressDirectoryRecord.tenant_id == clean_tid,
                    )
                    .values(is_active=is_active, updated_at_utc=now)
                )
                res = await session.execute(stmt)
                updated = (res.rowcount or 0) > 0 if isinstance(res, CursorResult) else False
                if not updated:
                    return Result.fail(
                        NotFoundError(
                            code="WEBHOOK_SLUG_NOT_FOUND",
                            message=(
                                f"Webhook slug '{clean_slug}' is not registered for this tenant."
                            ),
                            remediation_hint=(
                                "Verify endpoint ownership and slug before updating status."
                            ),
                        )
                    )
                return Result.ok(True)
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            logger.exception(
                "webhook_directory_toggle_failed",
                endpoint_slug=clean_slug,
                tenant_id=clean_tid,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="WEBHOOK_DIRECTORY_UNAVAILABLE",
                    message="Unable to update webhook ingress slug state in Control Plane.",
                    remediation_hint="Verify Control Plane database health and retry.",
                )
            )

    async def release_slug(
        self,
        *,
        endpoint_slug: str,
        tenant_id: str,
    ) -> Result[bool, DomainError]:
        clean_slug = endpoint_slug.strip()
        clean_tid = tenant_id.strip()
        try:
            async with self._db.transaction() as session:
                stmt = delete(ControlWebhookIngressDirectoryRecord).where(
                    ControlWebhookIngressDirectoryRecord.endpoint_slug == clean_slug,
                    ControlWebhookIngressDirectoryRecord.tenant_id == clean_tid,
                )
                res = await session.execute(stmt)
                deleted = (res.rowcount or 0) > 0 if isinstance(res, CursorResult) else False
                return Result.ok(deleted)
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            logger.exception(
                "webhook_directory_release_failed",
                endpoint_slug=clean_slug,
                tenant_id=clean_tid,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="WEBHOOK_DIRECTORY_UNAVAILABLE",
                    message="Unable to release webhook ingress slug from Control Plane.",
                    remediation_hint="Verify Control Plane database health and retry.",
                )
            )
