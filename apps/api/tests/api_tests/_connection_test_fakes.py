"""Shared in-memory fakes for Connections, Sync Runs, Webhooks, and OAuth2 API tests."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import datetime

from audit import RawEventAudit
from connections import (
    ConnectionEntityConfig,
    ConnectionSpec,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    EntityBatchPage,
    SyncRun,
    SyncRunStatus,
)
from energy_canonical import CanonicalSyncEntityType
from http_client import OAuth2TokenRecord, OAuth2TokenStorePort
from seedwork import DomainError, NotFoundError, Result
from webhooks import WebhookEndpoint, WebhookEndpointRepositoryPort, WebhookEventRoute


class InMemoryConnectionRepo:
    def __init__(self) -> None:
        self.connections: dict[str, ConnectionSpec] = {}
        self.entities: dict[str, ConnectionEntityConfig] = {}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self.connections.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self.connections.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self.connections.values() if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self.connections[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        removed = self.connections.pop(connection_id, None) is not None
        for eid in [k for k, v in self.entities.items() if v.connection_id == connection_id]:
            self.entities.pop(eid, None)
        return Result.ok(removed)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(e for e in self.entities.values() if e.connection_id == connection_id)

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(self.entities.values())

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self.entities.get(entity_id)

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        self.entities[entity.id] = entity
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        existing = self.entities.get(entity_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{entity_id}' not found",
                    remediation_hint="Save entity first",
                )
            )
        updated = replace(
            existing,
            checkpoint_cursor=checkpoint_cursor,
            total_records_synced=existing.total_records_synced + max(0, records_synced_delta),
            last_synced_at_utc=synced_at_utc,
            updated_at_utc=synced_at_utc,
        )
        self.entities[entity_id] = updated
        return Result.ok(updated)

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.entities.pop(entity_id, None) is not None)


class InMemorySyncRunRepo:
    def __init__(self) -> None:
        self.runs: dict[str, SyncRun] = {}

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs[run.id] = run
        return Result.ok(run)

    async def list_runs_by_connection(
        self, connection_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = connection_id
        return tuple(list(self.runs.values())[offset : offset + limit])

    async def list_runs_by_entity(
        self, connection_entity_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        matched = [r for r in self.runs.values() if r.connection_entity_id == connection_entity_id]
        return tuple(matched[offset : offset + limit])

    async def list_active_runs_by_entity(self, connection_entity_id: str) -> tuple[SyncRun, ...]:
        return tuple(
            r
            for r in self.runs.values()
            if r.connection_entity_id == connection_entity_id
            and r.status in {SyncRunStatus.QUEUED, SyncRunStatus.RUNNING}
        )

    async def count_runs_by_connection(self, connection_id: str) -> int:
        _ = connection_id
        return len(self.runs)


class InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: list[RawEventAudit] = []

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.id == event_id), None)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.payload_sha256 == payload_sha256), None)

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                e
                for e in self.events
                if e.source_system == source_system
                and e.event_type == event_type
                and e.external_dedup_key == external_dedup_key
            ),
            None,
        )

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                e
                for e in self.events
                if e.source_system == source_system and e.external_dedup_key == external_dedup_key
            ),
            None,
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        for idx, existing in enumerate(self.events):
            if existing.id == event.id:
                self.events[idx] = event
                return Result.ok(event)
        self.events.append(event)
        return Result.ok(event)


class FakeDiscoveryConnector:
    def __init__(self) -> None:
        self.last_headers: Mapping[str, str] | None = None

    async def test_connection(
        self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
    ) -> Result[str, DomainError]:
        self.last_headers = headers
        return Result.ok(f"HTTP 200 OK ({endpoint_url}/health)")

    async def discover_entities(
        self, endpoint_url: str, *, vendor: str, headers: Mapping[str, str] | None = None
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
        _ = (endpoint_url, vendor)
        self.last_headers = headers
        return Result.ok(
            (
                DiscoveredEntitySchema(
                    name="MeterAssets",
                    canonical_entity_type=CanonicalSyncEntityType.METER_ASSET.value,
                    primary_key="meter_serial",
                    description="Smart meter fleet",
                    fields=(DiscoveredEntityField("meter_serial", "string", False),),
                ),
                DiscoveredEntitySchema(
                    name="ServiceOrders",
                    canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER.value,
                    primary_key="external_order_id",
                    description="CIS orders",
                    fields=(DiscoveredEntityField("external_order_id", "string", False),),
                ),
            )
        )

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, cursor, headers)
        return Result.ok(EntityBatchPage(entity_name=entity_name, records=()))


class FakeSyncOrchestrator:
    def __init__(self) -> None:
        self.schedules: dict[str, str] = {}
        self.triggered: list[tuple[str, str, str, str | None]] = []
        self.triggered_strategies: list[str | None] = []
        self.canceled_workflows: list[str] = []

    async def upsert_sync_schedule(
        self,
        *,
        schedule_id: str,
        connection_id: str,
        connection_entity_id: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]:
        _ = (connection_id, connection_entity_id)
        self.schedules[schedule_id] = schedule_interval
        return Result.ok(schedule_id)

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        self.schedules.pop(schedule_id, None)
        return Result.ok(None)

    async def trigger_connection_entity_sync(
        self,
        *,
        connection_id: str,
        connection_entity_id: str,
        trigger_type: str,
        correlation_id: str,
        sync_run_id: str | None = None,
        raw_event_audit_id: str | None = None,
        sync_strategy: str | None = None,
    ) -> Result[str, DomainError]:
        _ = (correlation_id, sync_run_id)
        self.triggered.append(
            (connection_id, connection_entity_id, trigger_type, raw_event_audit_id)
        )
        self.triggered_strategies.append(sync_strategy)
        return Result.ok(f"wf-sync-{connection_entity_id}")

    async def cancel_entity_sync(self, *, workflow_id: str) -> Result[None, DomainError]:
        self.canceled_workflows.append(workflow_id)
        return Result.ok(None)


class FakeSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        val = self._secrets.get(secret_ref)
        if val is None:
            return Result.fail(
                NotFoundError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' not found",
                    remediation_hint="Configure secret",
                )
            )
        return Result.ok(val)


class InMemoryWebhookEndpointRepo(WebhookEndpointRepositoryPort):
    def __init__(self) -> None:
        self.endpoints: dict[str, WebhookEndpoint] = {}
        self.routes: dict[str, WebhookEventRoute] = {}

    def _hydrate(self, ep: WebhookEndpoint) -> WebhookEndpoint:
        routes = tuple(
            sorted(
                (r for r in self.routes.values() if r.endpoint_id == ep.id),
                key=lambda r: (r.priority, r.event_pattern, r.id),
            )
        )
        return replace(ep, event_routes=routes)

    async def list_endpoints(
        self, *, bound_connection_id: str | None = None
    ) -> tuple[WebhookEndpoint, ...]:
        return tuple(
            self._hydrate(ep)
            for ep in self.endpoints.values()
            if bound_connection_id is None or ep.bound_connection_id == bound_connection_id
        )

    async def get_by_id(self, endpoint_id: str) -> WebhookEndpoint | None:
        ep = self.endpoints.get(endpoint_id)
        return None if ep is None else self._hydrate(ep)

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        slug = endpoint_slug.strip().lower()
        for ep in self.endpoints.values():
            if ep.endpoint_slug == slug:
                return self._hydrate(ep)
        return None

    async def save_endpoint(
        self, endpoint: WebhookEndpoint
    ) -> Result[WebhookEndpoint, DomainError]:
        self.endpoints[endpoint.id] = endpoint
        return Result.ok(self._hydrate(endpoint))

    async def delete_endpoint(self, endpoint_id: str) -> Result[bool, DomainError]:
        removed = self.endpoints.pop(endpoint_id, None) is not None
        for rid in [k for k, v in self.routes.items() if v.endpoint_id == endpoint_id]:
            self.routes.pop(rid, None)
        return Result.ok(removed)

    async def save_route(self, route: WebhookEventRoute) -> Result[WebhookEventRoute, DomainError]:
        self.routes[route.id] = route
        return Result.ok(route)

    async def delete_route(self, *, endpoint_id: str, route_id: str) -> Result[bool, DomainError]:
        existing = self.routes.get(route_id)
        if existing is None or existing.endpoint_id != endpoint_id:
            return Result.ok(False)
        del self.routes[route_id]
        return Result.ok(True)


class InMemoryOAuth2TokenStore(OAuth2TokenStorePort):
    def __init__(self, initial: OAuth2TokenRecord | None = None) -> None:
        self._lock = asyncio.Lock()
        self.tokens: dict[str, OAuth2TokenRecord] = {}
        if initial is not None:
            self.tokens[initial.connection_id] = initial
        self.deleted_ids: list[str] = []

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        return self.tokens.get(connection_id)

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        async with self._lock:
            res = await refresher(self.tokens.get(connection_id))
            if res.is_ok:
                self.tokens[connection_id] = res.unwrap()
            return res

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        self.deleted_ids.append(connection_id)
        return Result.ok(self.tokens.pop(connection_id, None) is not None)
