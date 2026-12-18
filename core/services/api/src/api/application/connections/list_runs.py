"""Co-located CQRS queries and use cases for listing connection and entity sync runs."""

from __future__ import annotations

from dataclasses import dataclass

from api.application.connections._shared import store_unavailable
from connections import ConnectionRepositoryPort, SyncRun, SyncRunRepositoryPort
from seedwork import DomainError, NotFoundError, Result


@dataclass(frozen=True)
class ListConnectionRunsQuery:
    connection_id: str
    limit: int = 50
    offset: int = 0


class ListConnectionRunsUseCase:
    """List recent Master Data Sync runs for a connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo

    async def execute(
        self, query: ListConnectionRunsQuery
    ) -> Result[tuple[SyncRun, ...], DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(store_unavailable())
        conn = await self._repo.get_by_id(query.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{query.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        runs = await self._runs.list_runs_by_connection(
            conn.id,
            limit=max(1, min(query.limit, 200)),
            offset=max(0, query.offset),
        )
        return Result.ok(tuple(runs))


@dataclass(frozen=True)
class ListEntityRunsQuery:
    connection_id: str
    entity_id: str
    limit: int = 50
    offset: int = 0


class ListEntityRunsUseCase:
    """List sync runs scoped strictly to a single configured entity on a connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo

    async def execute(self, query: ListEntityRunsQuery) -> Result[tuple[SyncRun, ...], DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(store_unavailable())
        entity = await self._repo.get_entity_by_id(query.entity_id)
        if entity is None or entity.connection_id != query.connection_id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=(
                        f"Entity '{query.entity_id}' was not found on connection "
                        f"'{query.connection_id}'."
                    ),
                    remediation_hint="Verify connection_id and entity_id.",
                )
            )
        runs = await self._runs.list_runs_by_entity(
            entity.id,
            limit=max(1, min(query.limit, 200)),
            offset=max(0, query.offset),
        )
        return Result.ok(tuple(runs))
