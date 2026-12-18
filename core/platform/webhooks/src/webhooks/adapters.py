"""Explicit SQLAlchemy Data Mapper repository for Unified Webhook Endpoints & Event Routes."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort, run_db_read, run_db_write_result
from database.exceptions import DatabaseError, DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from seedwork import ConflictError, DomainError, NotFoundError, Result, ValidationError
from webhooks.domain import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)
from webhooks.models import WebhookEndpointRecord, WebhookEventRouteRecord
from webhooks.ports import WebhookEndpointRepositoryPort


def webhook_route_to_domain(record: WebhookEventRouteRecord) -> WebhookEventRoute:
    return WebhookEventRoute(
        id=record.id,
        endpoint_id=record.endpoint_id,
        event_pattern=record.event_pattern,
        payload_semantic=PayloadSemantic(record.payload_semantic),
        dispatch_mode=WebhookDispatchMode(record.dispatch_mode),
        target_ref=record.target_ref,
        correlation_key_path=record.correlation_key_path,
        priority=record.priority,
        is_active=record.is_active,
        created_at_utc=record.created_at_utc,
    )


def webhook_route_to_record(route: WebhookEventRoute) -> WebhookEventRouteRecord:
    return WebhookEventRouteRecord(
        id=route.id,
        endpoint_id=route.endpoint_id,
        event_pattern=route.event_pattern,
        payload_semantic=route.payload_semantic.value,
        dispatch_mode=route.dispatch_mode.value,
        target_ref=route.target_ref,
        correlation_key_path=route.correlation_key_path,
        priority=route.priority,
        is_active=route.is_active,
        created_at_utc=route.created_at_utc,
    )


def webhook_endpoint_to_domain(
    record: WebhookEndpointRecord,
    routes: tuple[WebhookEventRoute, ...] = (),
) -> WebhookEndpoint:
    return WebhookEndpoint(
        id=record.id,
        endpoint_slug=record.endpoint_slug,
        name=record.name,
        description=record.description,
        verification_strategy=VerificationStrategy(record.verification_strategy),
        primary_secret_ref=record.primary_secret_ref,
        secondary_secret_ref=record.secondary_secret_ref,
        allowed_mtls_subject=record.allowed_mtls_subject,
        secret_rotated_at_utc=record.secret_rotated_at_utc,
        bound_connection_id=record.bound_connection_id,
        is_active=record.is_active,
        event_routes=routes,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def webhook_endpoint_to_record(endpoint: WebhookEndpoint) -> WebhookEndpointRecord:
    return WebhookEndpointRecord(
        id=endpoint.id,
        endpoint_slug=endpoint.endpoint_slug,
        name=endpoint.name,
        description=endpoint.description,
        verification_strategy=endpoint.verification_strategy.value,
        primary_secret_ref=endpoint.primary_secret_ref,
        secondary_secret_ref=endpoint.secondary_secret_ref,
        allowed_mtls_subject=endpoint.allowed_mtls_subject,
        secret_rotated_at_utc=endpoint.secret_rotated_at_utc,
        bound_connection_id=endpoint.bound_connection_id,
        is_active=endpoint.is_active,
        created_at_utc=endpoint.created_at_utc,
        updated_at_utc=endpoint.updated_at_utc,
    )


class SqlAlchemyWebhookEndpointRepository(WebhookEndpointRepositoryPort):
    """PostgreSQL SQLAlchemy adapter for Unified Inbound Webhook Endpoints & Routes."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def _load_routes_map(
        self, endpoint_ids: tuple[str, ...]
    ) -> dict[str, tuple[WebhookEventRoute, ...]]:
        if not endpoint_ids:
            return {}
        stmt = (
            select(WebhookEventRouteRecord)
            .where(WebhookEventRouteRecord.endpoint_id.in_(endpoint_ids))
            .order_by(
                WebhookEventRouteRecord.priority.asc(),
                WebhookEventRouteRecord.event_pattern.asc(),
                WebhookEventRouteRecord.id.asc(),
            )
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        grouped: dict[str, list[WebhookEventRoute]] = {}
        for row in rows:
            grouped.setdefault(row.endpoint_id, []).append(webhook_route_to_domain(row))
        return {ep_id: tuple(items) for ep_id, items in grouped.items()}

    async def list_endpoints(
        self,
        *,
        bound_connection_id: str | None = None,
    ) -> tuple[WebhookEndpoint, ...]:
        stmt = select(WebhookEndpointRecord).order_by(
            WebhookEndpointRecord.endpoint_slug.asc(),
            WebhookEndpointRecord.id.asc(),
        )
        if bound_connection_id is not None:
            stmt = stmt.where(
                WebhookEndpointRecord.bound_connection_id == bound_connection_id.strip()
            )
        records = (await self._session.execute(stmt)).scalars().all()
        routes_map = await self._load_routes_map(tuple(r.id for r in records))
        return tuple(webhook_endpoint_to_domain(r, routes_map.get(r.id, ())) for r in records)

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        record = await self._session.get(WebhookEndpointRecord, endpoint_id.strip())
        if record is None:
            return None
        routes_map = await self._load_routes_map((record.id,))
        return webhook_endpoint_to_domain(record, routes_map.get(record.id, ()))

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        stmt = select(WebhookEndpointRecord).where(
            WebhookEndpointRecord.endpoint_slug == endpoint_slug.strip().lower()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        if record is None:
            return None
        routes_map = await self._load_routes_map((record.id,))
        return webhook_endpoint_to_domain(record, routes_map.get(record.id, ()))

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        existing = (
            await self._session.execute(
                select(WebhookEndpointRecord)
                .where(WebhookEndpointRecord.id == endpoint.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = webhook_endpoint_to_record(endpoint)
                    self._session.add(record)
                    await self._session.flush()
                    routes_map = await self._load_routes_map((record.id,))
                    return Result.ok(
                        webhook_endpoint_to_domain(record, routes_map.get(record.id, ()))
                    )
                existing.endpoint_slug = endpoint.endpoint_slug
                existing.name = endpoint.name
                existing.description = endpoint.description
                existing.verification_strategy = endpoint.verification_strategy.value
                existing.primary_secret_ref = endpoint.primary_secret_ref
                existing.secondary_secret_ref = endpoint.secondary_secret_ref
                existing.allowed_mtls_subject = endpoint.allowed_mtls_subject
                existing.secret_rotated_at_utc = endpoint.secret_rotated_at_utc
                existing.bound_connection_id = endpoint.bound_connection_id
                existing.is_active = endpoint.is_active
                existing.updated_at_utc = endpoint.updated_at_utc
                await self._session.flush()
                routes_map = await self._load_routes_map((existing.id,))
                return Result.ok(
                    webhook_endpoint_to_domain(existing, routes_map.get(existing.id, ()))
                )
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_WEBHOOK_ENDPOINT_SLUG",
                    message=f"Webhook endpoint slug '{endpoint.endpoint_slug}' already exists.",
                    remediation_hint="Choose a unique endpoint_slug or update the existing endpoint.",
                )
            )
        except ForeignKeyViolationError:
            return Result.fail(
                NotFoundError(
                    code="BOUND_CONNECTION_NOT_FOUND",
                    message=f"Bound connection '{endpoint.bound_connection_id}' does not exist.",
                    remediation_hint="Select an active outbound connection or leave bound_connection_id unset.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_ENDPOINT_STATE",
                    message=f"Webhook endpoint violated database constraints: {exc}",
                    remediation_hint="Verify verification_strategy, secret_ref, and allowed_mtls_subject.",
                )
            )

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (
                    await self._session.execute(
                        select(WebhookEndpointRecord)
                        .where(WebhookEndpointRecord.id == endpoint_id.strip())
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                ).scalar_one_or_none()
                if existing is None:
                    return Result.ok(False)
                await self._session.delete(existing)
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(
                ConflictError(
                    code="WEBHOOK_ENDPOINT_DELETE_FAILED",
                    message=f"Could not delete webhook endpoint '{endpoint_id}': {exc}",
                    remediation_hint="Retry or remove dependent references first.",
                )
            )

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        existing = (
            await self._session.execute(
                select(WebhookEventRouteRecord)
                .where(WebhookEventRouteRecord.id == route.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        if existing is not None and existing.endpoint_id != route.endpoint_id:
            return Result.fail(
                ConflictError(
                    code="WEBHOOK_ROUTE_ENDPOINT_MISMATCH",
                    message=(
                        f"Webhook route '{route.id}' belongs to endpoint "
                        f"'{existing.endpoint_id}', not '{route.endpoint_id}'."
                    ),
                    remediation_hint="Update routes only under their owning webhook endpoint.",
                )
            )
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = webhook_route_to_record(route)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(webhook_route_to_domain(record))
                existing.event_pattern = route.event_pattern
                existing.payload_semantic = route.payload_semantic.value
                existing.dispatch_mode = route.dispatch_mode.value
                existing.target_ref = route.target_ref
                existing.correlation_key_path = route.correlation_key_path
                existing.priority = route.priority
                existing.is_active = route.is_active
                await self._session.flush()
                return Result.ok(webhook_route_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_WEBHOOK_ROUTE_PATTERN",
                    message=(
                        f"Event pattern '{route.event_pattern}' already exists on endpoint "
                        f"'{route.endpoint_id}'."
                    ),
                    remediation_hint="Update or delete the existing route for this event_pattern.",
                )
            )
        except ForeignKeyViolationError:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{route.endpoint_id}' does not exist.",
                    remediation_hint="Provision the WebhookEndpoint before adding event routes.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_ROUTE_STATE",
                    message=f"Webhook route violated database constraints: {exc}",
                    remediation_hint="Verify payload_semantic, dispatch_mode, and correlation_key_path.",
                )
            )

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                existing = (
                    await self._session.execute(
                        select(WebhookEventRouteRecord)
                        .where(
                            WebhookEventRouteRecord.id == route_id.strip(),
                            WebhookEventRouteRecord.endpoint_id == endpoint_id.strip(),
                        )
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                ).scalar_one_or_none()
                if existing is None:
                    return Result.ok(False)
                await self._session.delete(existing)
                await self._session.flush()
                return Result.ok(True)
        except DatabaseError as exc:
            return Result.fail(
                ConflictError(
                    code="WEBHOOK_ROUTE_DELETE_FAILED",
                    message=f"Could not delete webhook route '{route_id}': {exc}",
                    remediation_hint="Retry the delete request.",
                )
            )


class DatabaseProviderWebhookEndpointRepository(WebhookEndpointRepositoryPort):
    """Session-per-operation WebhookEndpointRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWebhookEndpointRepository(s).list_endpoints(
                bound_connection_id=bound_connection_id
            ),
        )

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).get_by_id(endpoint_id)
        )

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).get_by_slug(endpoint_slug)
        )

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).save_endpoint(endpoint)
        )

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).delete_endpoint(endpoint_id)
        )

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWebhookEndpointRepository(s).save_route(route)
        )

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyWebhookEndpointRepository(s).delete_route(
                endpoint_id=endpoint_id,
                route_id=route_id,
            ),
        )
