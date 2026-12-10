"""Session-per-operation PostgreSQL repository adapters for Connections, SyncRuns, and RawEvents."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    SyncRun,
    SyncRunRepositoryPort,
)
from database import DatabaseProvider
from energy_store import (
    SqlAlchemyConnectionRepository,
    SqlAlchemyOAuth2TokenRepository,
    SqlAlchemyRawEventAuditRepository,
    SqlAlchemySyncRunRepository,
)
from security import TokenCipherPort
from seedwork import DomainError, Result


async def _run_read[T](
    db_provider: DatabaseProvider,
    fn: Callable[[AsyncSession], Awaitable[T]],
) -> T:
    async with db_provider.session() as session:
        return await fn(session)


async def _run_write_result[T](
    db_provider: DatabaseProvider,
    fn: Callable[[AsyncSession], Awaitable[Result[T, DomainError]]],
) -> Result[T, DomainError]:
    async with db_provider.session() as session:
        res = await fn(session)
        if res.is_err:
            await session.rollback()
            return res
        await session.commit()
        return res


class DatabaseProviderConnectionStore(ConnectionRepositoryPort):
    """Concurrency-safe ConnectionRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return await _run_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_connections()
        )

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return await _run_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_by_id(connection_id)
        )

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return await _run_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_by_slug(slug)
        )

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return await _run_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).save_connection(spec)
        )

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return await _run_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).delete_connection(connection_id)
        )

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return await _run_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_entities(connection_id)
        )

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return await _run_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_all_entities()
        )

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return await _run_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_entity_by_id(entity_id)
        )

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return await _run_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).save_entity(entity)
        )

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return await _run_write_result(
            self._db,
            lambda s: SqlAlchemyConnectionRepository(s).record_entity_sync_progress(
                entity_id=entity_id,
                checkpoint_cursor=checkpoint_cursor,
                records_synced_delta=records_synced_delta,
                synced_at_utc=synced_at_utc,
            ),
        )

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return await _run_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).delete_entity(entity_id)
        )


class DatabaseProviderSyncRunStore(SyncRunRepositoryPort):
    """Concurrency-safe SyncRunRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return await _run_read(
            self._db, lambda s: SqlAlchemySyncRunRepository(s).get_run_by_id(run_id)
        )

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        return await _run_write_result(
            self._db, lambda s: SqlAlchemySyncRunRepository(s).save_run(run)
        )

    async def list_runs_by_connection(
        self,
        connection_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]:
        return await _run_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).list_runs_by_connection(
                connection_id, limit=limit, offset=offset
            ),
        )

    async def count_runs_by_connection(self, connection_id: str) -> int:
        return await _run_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).count_runs_by_connection(connection_id),
        )


class DatabaseProviderRawEventStore(RawEventAuditRepositoryPort):
    """Concurrency-safe RawEventAuditRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return await _run_read(
            self._db, lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_id(event_id)
        )

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return await _run_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_sha256(payload_sha256),
        )

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return await _run_read(
            self._db,
            lambda s: SqlAlchemyRawEventAuditRepository(s).get_by_dedup_key(
                source_system=source_system,
                event_type=event_type,
                external_dedup_key=external_dedup_key,
            ),
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        return await _run_write_result(
            self._db, lambda s: SqlAlchemyRawEventAuditRepository(s).save(event)
        )


class DatabaseProviderOAuth2TokenStore(OAuth2TokenStorePort):
    """Concurrency-safe OAuth2TokenStorePort backed by PostgreSQL advisory-locked transactions."""

    def __init__(self, db_provider: DatabaseProvider, *, cipher: TokenCipherPort) -> None:
        self._db = db_provider
        self._cipher = cipher

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        return await _run_read(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).get_token(
                connection_id
            ),
        )

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        return await _run_write_result(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).refresh_under_lock(
                connection_id, refresher
            ),
        )

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        return await _run_write_result(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).delete_token(
                connection_id
            ),
        )


__all__ = [
    "DatabaseProviderConnectionStore",
    "DatabaseProviderOAuth2TokenStore",
    "DatabaseProviderRawEventStore",
    "DatabaseProviderSyncRunStore",
]
