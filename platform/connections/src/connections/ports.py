"""Repository Protocols for Connections, Sync Runs, and OAuth2 token store."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from connections.domain import ConnectionEntityConfig, ConnectionSpec, SyncRun
from seedwork import DomainError, Result


class ConnectionRepositoryPort(Protocol):
    """Repository port for self-service ConnectionSpec and ConnectionEntityConfig records."""

    async def list_connections(self) -> tuple[ConnectionSpec, ...]: ...

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None: ...

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None: ...

    async def save_connection(
        self, spec: ConnectionSpec
    ) -> Result[ConnectionSpec, DomainError]: ...

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]: ...

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]: ...

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]: ...

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None: ...

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]: ...

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]: ...

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]: ...


class SyncRunRepositoryPort(Protocol):
    """Repository port for durable connection entity sync execution history."""

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]: ...

    async def get_run_by_id(self, run_id: str) -> SyncRun | None: ...

    async def list_runs_by_connection(
        self,
        connection_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]: ...

    async def list_runs_by_entity(
        self,
        connection_entity_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]: ...

    async def list_active_runs_by_entity(
        self,
        connection_entity_id: str,
    ) -> tuple[SyncRun, ...]: ...

    async def count_runs_by_connection(self, connection_id: str) -> int: ...
