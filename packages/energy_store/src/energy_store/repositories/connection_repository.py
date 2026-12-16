"""Explicit SQLAlchemy Data Mapper repositories for Connections, ConnectionEntities, and SyncRuns."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import desc, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
    ConnectionTestStatus,
    SyncFromWindow,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
)
from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy_store.models import ConnectionEntityRecord, ConnectionRecord, SyncRunRecord
from seedwork import ConflictError, DomainError, NotFoundError, Result


def connection_to_domain(record: ConnectionRecord) -> ConnectionSpec:
    return ConnectionSpec(
        id=record.id,
        slug=record.slug,
        name=record.name,
        category=ConnectionCategory(record.category),
        vendor=record.vendor,
        protocol=ConnectionProtocol(record.protocol),
        endpoint_url=record.endpoint_url,
        auth_type=ConnectionAuthType(record.auth_type),
        secret_ref=record.secret_ref,
        mtls_cert_path=record.mtls_cert_path,
        status=ConnectionStatus(record.status),
        public_config_json=dict(record.public_config_json),
        last_tested_at_utc=record.last_tested_at_utc,
        last_test_status=(
            ConnectionTestStatus(record.last_test_status)
            if record.last_test_status is not None
            else None
        ),
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def connection_to_record(spec: ConnectionSpec) -> ConnectionRecord:
    return ConnectionRecord(
        id=spec.id,
        slug=spec.slug,
        name=spec.name,
        category=spec.category.value,
        vendor=spec.vendor,
        protocol=spec.protocol.value,
        endpoint_url=spec.endpoint_url,
        auth_type=spec.auth_type.value,
        secret_ref=spec.secret_ref,
        mtls_cert_path=spec.mtls_cert_path,
        status=spec.status.value,
        public_config_json=dict(spec.public_config_json),
        last_tested_at_utc=spec.last_tested_at_utc,
        last_test_status=spec.last_test_status.value if spec.last_test_status is not None else None,
        created_at_utc=spec.created_at_utc,
        updated_at_utc=spec.updated_at_utc,
    )


def connection_entity_to_domain(record: ConnectionEntityRecord) -> ConnectionEntityConfig:
    return ConnectionEntityConfig(
        id=record.id,
        connection_id=record.connection_id,
        source_entity_name=record.source_entity_name,
        canonical_entity_type=CanonicalSyncEntityType(record.canonical_entity_type),
        is_enabled=record.is_enabled,
        sync_mode=SyncMode(record.sync_mode),
        sync_strategy=SyncStrategy(record.sync_strategy),
        sync_from=SyncFromWindow(record.sync_from),
        sync_from_at_utc=record.sync_from_at_utc,
        schedule_interval=record.schedule_interval,
        temporal_schedule_id=record.temporal_schedule_id,
        schema_json=dict(record.schema_json),
        checkpoint_cursor=record.checkpoint_cursor,
        total_records_synced=record.total_records_synced,
        last_synced_at_utc=record.last_synced_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def connection_entity_to_record(entity: ConnectionEntityConfig) -> ConnectionEntityRecord:
    return ConnectionEntityRecord(
        id=entity.id,
        connection_id=entity.connection_id,
        source_entity_name=entity.source_entity_name,
        canonical_entity_type=entity.canonical_entity_type.value,
        is_enabled=entity.is_enabled,
        sync_mode=entity.sync_mode.value,
        sync_strategy=entity.sync_strategy.value,
        sync_from=entity.sync_from.value,
        sync_from_at_utc=entity.sync_from_at_utc,
        schedule_interval=entity.schedule_interval,
        temporal_schedule_id=entity.temporal_schedule_id,
        schema_json=dict(entity.schema_json),
        checkpoint_cursor=entity.checkpoint_cursor,
        total_records_synced=entity.total_records_synced,
        last_synced_at_utc=entity.last_synced_at_utc,
        updated_at_utc=entity.updated_at_utc,
    )


def sync_run_to_domain(record: SyncRunRecord) -> SyncRun:
    return SyncRun(
        id=record.id,
        connection_entity_id=record.connection_entity_id,
        trigger_type=SyncTriggerType(record.trigger_type),
        sync_strategy=SyncStrategy(record.sync_strategy),
        temporal_workflow_id=record.temporal_workflow_id,
        correlation_id=record.correlation_id,
        status=SyncRunStatus(record.status),
        records_fetched=record.records_fetched,
        records_synced=record.records_synced,
        records_failed=record.records_failed,
        error_detail=record.error_detail,
        started_at_utc=record.started_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def sync_run_to_record(run: SyncRun) -> SyncRunRecord:
    return SyncRunRecord(
        id=run.id,
        connection_entity_id=run.connection_entity_id,
        trigger_type=run.trigger_type.value,
        sync_strategy=run.sync_strategy.value,
        temporal_workflow_id=run.temporal_workflow_id,
        correlation_id=run.correlation_id,
        status=run.status.value,
        records_fetched=run.records_fetched,
        records_synced=run.records_synced,
        records_failed=run.records_failed,
        error_detail=run.error_detail,
        started_at_utc=run.started_at_utc,
        completed_at_utc=run.completed_at_utc,
    )


class SqlAlchemyConnectionRepository(ConnectionRepositoryPort):
    """PostgreSQL repository for ConnectionSpec and ConnectionEntityConfig records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        stmt = select(ConnectionRecord).order_by(ConnectionRecord.name.asc())
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(connection_to_domain(r) for r in rows)

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        record = await self._session.get(ConnectionRecord, connection_id.strip())
        return None if record is None else connection_to_domain(record)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        stmt = select(ConnectionRecord).where(ConnectionRecord.slug == slug.strip().lower())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else connection_to_domain(record)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        existing = await self._session.get(ConnectionRecord, spec.id)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = connection_to_record(spec)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(connection_to_domain(record))
                existing.slug = spec.slug
                existing.name = spec.name
                existing.category = spec.category.value
                existing.vendor = spec.vendor
                existing.protocol = spec.protocol.value
                existing.endpoint_url = spec.endpoint_url
                existing.auth_type = spec.auth_type.value
                existing.secret_ref = spec.secret_ref
                existing.mtls_cert_path = spec.mtls_cert_path
                existing.status = spec.status.value
                existing.public_config_json = dict(spec.public_config_json)
                existing.last_tested_at_utc = spec.last_tested_at_utc
                existing.last_test_status = (
                    spec.last_test_status.value if spec.last_test_status is not None else None
                )
                existing.updated_at_utc = spec.updated_at_utc
                await self._session.flush()
                return Result.ok(connection_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_CONNECTION_SLUG",
                    message=f"A connection with slug '{spec.slug}' already exists.",
                    remediation_hint="Choose a unique connection slug.",
                )
            )

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        existing = await self._session.get(ConnectionRecord, connection_id.strip())
        if existing is None:
            return Result.ok(False)
        async with self._session.begin_nested(), intercept_db_errors():
            await self._session.delete(existing)
            await self._session.flush()
        return Result.ok(True)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        stmt = (
            select(ConnectionEntityRecord)
            .where(ConnectionEntityRecord.connection_id == connection_id.strip())
            .order_by(ConnectionEntityRecord.source_entity_name.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(connection_entity_to_domain(r) for r in rows)

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        stmt = select(ConnectionEntityRecord).order_by(
            ConnectionEntityRecord.connection_id.asc(),
            ConnectionEntityRecord.source_entity_name.asc(),
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(connection_entity_to_domain(r) for r in rows)

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        record = await self._session.get(ConnectionEntityRecord, entity_id.strip())
        return None if record is None else connection_entity_to_domain(record)

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        existing = await self._session.get(ConnectionEntityRecord, entity.id)
        if existing is None:
            stmt = select(ConnectionEntityRecord).where(
                ConnectionEntityRecord.connection_id == entity.connection_id,
                ConnectionEntityRecord.source_entity_name == entity.source_entity_name,
            )
            existing = (await self._session.execute(stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = connection_entity_to_record(entity)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(connection_entity_to_domain(record))
                existing.canonical_entity_type = entity.canonical_entity_type.value
                existing.is_enabled = entity.is_enabled
                existing.sync_mode = entity.sync_mode.value
                existing.sync_strategy = entity.sync_strategy.value
                existing.sync_from = entity.sync_from.value
                existing.sync_from_at_utc = entity.sync_from_at_utc
                existing.schedule_interval = entity.schedule_interval
                existing.temporal_schedule_id = entity.temporal_schedule_id
                existing.schema_json = dict(entity.schema_json)
                existing.checkpoint_cursor = entity.checkpoint_cursor
                existing.total_records_synced = entity.total_records_synced
                existing.last_synced_at_utc = entity.last_synced_at_utc
                existing.updated_at_utc = entity.updated_at_utc
                await self._session.flush()
                return Result.ok(connection_entity_to_domain(existing))
        except ForeignKeyViolationError:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Parent connection '{entity.connection_id}' does not exist.",
                    remediation_hint="Create the parent connection before adding sync entities.",
                )
            )
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_CONNECTION_ENTITY",
                    message=(
                        f"Entity '{entity.source_entity_name}' is already configured on "
                        f"connection '{entity.connection_id}'."
                    ),
                    remediation_hint="Update the existing entity configuration instead.",
                )
            )

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        """Atomically increment total_records_synced and advance checkpoint cursor in SQL."""
        safe_delta = max(0, records_synced_delta)
        stmt = (
            update(ConnectionEntityRecord)
            .where(ConnectionEntityRecord.id == entity_id.strip())
            .values(
                checkpoint_cursor=checkpoint_cursor,
                total_records_synced=ConnectionEntityRecord.total_records_synced + safe_delta,
                last_synced_at_utc=synced_at_utc,
                updated_at_utc=synced_at_utc,
            )
            .returning(ConnectionEntityRecord)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            updated = (await self._session.execute(stmt)).scalar_one_or_none()
            await self._session.flush()
        if updated is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"ConnectionEntity '{entity_id}' was not found.",
                    remediation_hint="Verify connection_entity_id before recording sync progress.",
                )
            )
        return Result.ok(connection_entity_to_domain(updated))

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        existing = await self._session.get(ConnectionEntityRecord, entity_id.strip())
        if existing is None:
            return Result.ok(False)
        async with self._session.begin_nested(), intercept_db_errors():
            await self._session.delete(existing)
            await self._session.flush()
        return Result.ok(True)


class SqlAlchemySyncRunRepository(SyncRunRepositoryPort):
    """PostgreSQL repository for ConnectionEntitySyncWorkflow execution history."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        existing = await self._session.get(SyncRunRecord, run.id)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = sync_run_to_record(run)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(sync_run_to_domain(record))
                existing.temporal_workflow_id = run.temporal_workflow_id
                existing.sync_strategy = run.sync_strategy.value
                existing.status = run.status.value
                existing.records_fetched = run.records_fetched
                existing.records_synced = run.records_synced
                existing.records_failed = run.records_failed
                existing.error_detail = run.error_detail
                existing.completed_at_utc = run.completed_at_utc
                await self._session.flush()
                return Result.ok(sync_run_to_domain(existing))
        except ForeignKeyViolationError:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"ConnectionEntity '{run.connection_entity_id}' does not exist.",
                    remediation_hint="Verify connection_entity_id before saving SyncRun.",
                )
            )

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        record = await self._session.get(SyncRunRecord, run_id.strip())
        return None if record is None else sync_run_to_domain(record)

    async def list_runs_by_connection(
        self,
        connection_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]:
        safe_limit = max(1, min(limit, 200))
        safe_offset = max(0, offset)
        stmt = (
            select(SyncRunRecord)
            .join(
                ConnectionEntityRecord,
                SyncRunRecord.connection_entity_id == ConnectionEntityRecord.id,
            )
            .where(ConnectionEntityRecord.connection_id == connection_id.strip())
            .order_by(desc(SyncRunRecord.started_at_utc), desc(SyncRunRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(sync_run_to_domain(r) for r in rows)

    async def list_runs_by_entity(
        self,
        connection_entity_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]:
        safe_limit = max(1, min(limit, 200))
        safe_offset = max(0, offset)
        stmt = (
            select(SyncRunRecord)
            .where(SyncRunRecord.connection_entity_id == connection_entity_id.strip())
            .order_by(desc(SyncRunRecord.started_at_utc), desc(SyncRunRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(sync_run_to_domain(r) for r in rows)

    async def list_active_runs_by_entity(
        self,
        connection_entity_id: str,
    ) -> tuple[SyncRun, ...]:
        stmt = (
            select(SyncRunRecord)
            .where(
                SyncRunRecord.connection_entity_id == connection_entity_id.strip(),
                SyncRunRecord.status.in_((SyncRunStatus.QUEUED.value, SyncRunStatus.RUNNING.value)),
            )
            .order_by(desc(SyncRunRecord.started_at_utc), desc(SyncRunRecord.id))
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(sync_run_to_domain(r) for r in rows)

    async def count_runs_by_connection(self, connection_id: str) -> int:
        stmt = (
            select(func.count(SyncRunRecord.id))
            .join(
                ConnectionEntityRecord,
                SyncRunRecord.connection_entity_id == ConnectionEntityRecord.id,
            )
            .where(ConnectionEntityRecord.connection_id == connection_id.strip())
        )
        return int((await self._session.execute(stmt)).scalar_one())
