"""Read use cases for Connector Catalog, Active Connections list, and Connection Detail."""

from __future__ import annotations

from collections.abc import Sequence

from api.application.connections._shared import match_health, store_unavailable
from api.application.connections.responses import (
    ActiveConnectionSummaryDto,
    ConnectionDetailDto,
)
from api.ports import ConnectionHealthDto, ConnectionHealthPort
from connections import (
    PLATFORM_CONNECTOR_CATALOG,
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectorCatalogItemDto,
    SyncRunRepositoryPort,
)
from seedwork import DomainError, NotFoundError, Result


class ListConnectorCatalogUseCase:
    """Return the composed Connector Directory Cards available in this cell."""

    def __init__(
        self,
        *,
        catalog: Sequence[ConnectorCatalogItemDto] = PLATFORM_CONNECTOR_CATALOG,
    ) -> None:
        self._catalog: tuple[ConnectorCatalogItemDto, ...] = tuple(catalog)

    def execute(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return self._catalog


class ListConnectionsUseCase:
    """List all active DB-managed connections enriched with entity counts & live mTLS health."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        connection_health: ConnectionHealthPort | None = None,
    ) -> None:
        self._repo = connection_repo
        self._health = connection_health

    async def execute(self) -> Result[tuple[ActiveConnectionSummaryDto, ...], DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        connections = await self._repo.list_connections()
        all_entities = await self._repo.list_all_entities()
        entities_by_conn: dict[str, list[ConnectionEntityConfig]] = {}
        for entity in all_entities:
            entities_by_conn.setdefault(entity.connection_id, []).append(entity)
        health_items: tuple[ConnectionHealthDto, ...] = (
            await self._health.list_connection_health() if self._health is not None else ()
        )
        summaries: list[ActiveConnectionSummaryDto] = []
        for conn in connections:
            entities = entities_by_conn.get(conn.id, [])
            enabled = sum(1 for e in entities if e.is_enabled)
            total_synced = sum(e.total_records_synced for e in entities)
            synced_timestamps = [
                e.last_synced_at_utc for e in entities if e.last_synced_at_utc is not None
            ]
            last_synced = max(synced_timestamps) if synced_timestamps else None
            summaries.append(
                ActiveConnectionSummaryDto(
                    connection=conn,
                    entity_count=len(entities),
                    enabled_entity_count=enabled,
                    total_records_synced=total_synced,
                    last_synced_at_utc=last_synced,
                    health=match_health(conn, health_items),
                )
            )
        return Result.ok(tuple(summaries))


class GetConnectionDetailUseCase:
    """Fetch a single connection with its configured entities, recent sync runs, and live health."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
        connection_health: ConnectionHealthPort | None = None,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo
        self._health = connection_health

    async def execute(self, connection_id: str) -> Result[ConnectionDetailDto, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        conn = await self._repo.get_by_id(connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID and try again.",
                )
            )
        entities = tuple(await self._repo.list_entities(conn.id))
        runs = (
            tuple(await self._runs.list_runs_by_connection(conn.id, limit=25, offset=0))
            if self._runs is not None
            else ()
        )
        health_items = (
            await self._health.list_connection_health() if self._health is not None else ()
        )
        return Result.ok(
            ConnectionDetailDto(
                connection=conn,
                entities=entities,
                recent_runs=runs,
                health=match_health(conn, health_items),
            )
        )
