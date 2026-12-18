"""Explicit SQLAlchemy Data Mapper repositories for Connections, SyncRuns & OAuth2 tokens."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import structlog
from sqlalchemy import delete, desc, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from connections.domain import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionsIdPrefix,
    ConnectionSpec,
    ConnectionStatus,
    ConnectionTestStatus,
    SyncFromWindow,
    SyncMode,
    SyncRun,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
)
from connections.models import (
    ConnectionEntityRecord,
    ConnectionOAuthTokenRecord,
    ConnectionRecord,
    SyncRunRecord,
)
from connections.ports import (
    ConnectionRepositoryPort,
    SyncRunQueryPort,
    SyncRunRepositoryPort,
)
from database import SessionProviderPort, run_db_read, run_db_write_result
from database.exceptions import DatabaseError, DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from http_client.oauth2 import OAuth2TokenRecord, OAuth2TokenStorePort
from security import TokenCipherPort
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    ValidationError,
    generate_id,
    require_aware_utc,
)

logger = structlog.get_logger(__name__)


def connection_to_domain(record: ConnectionRecord) -> ConnectionSpec:
    return ConnectionSpec(
        id=record.id,
        slug=record.slug,
        name=record.name,
        category=record.category,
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
        category=str(spec.category),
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
        canonical_entity_type=record.canonical_entity_type,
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
        canonical_entity_type=str(entity.canonical_entity_type),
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


def oauth2_token_to_domain(
    record: ConnectionOAuthTokenRecord,
    *,
    cipher: TokenCipherPort,
) -> Result[OAuth2TokenRecord, DomainError]:
    """Explicit Data Mapper decrypting a ``ConnectionOAuthTokenRecord`` into ``OAuth2TokenRecord``."""
    access_res = cipher.decrypt(record.access_token_ciphertext)
    if access_res.is_err:
        return Result.fail(access_res.unwrap_err())
    refresh_token: str | None = None
    if record.refresh_token_ciphertext is not None:
        refresh_res = cipher.decrypt(record.refresh_token_ciphertext)
        if refresh_res.is_err:
            return Result.fail(refresh_res.unwrap_err())
        refresh_token = refresh_res.unwrap()
    return Result.ok(
        OAuth2TokenRecord(
            connection_id=record.connection_id,
            access_token=access_res.unwrap(),
            refresh_token=refresh_token,
            token_type=record.token_type,
            expires_at_utc=record.expires_at_utc.astimezone(UTC),
            updated_at_utc=record.updated_at_utc.astimezone(UTC),
        )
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
        lock_stmt = (
            select(ConnectionRecord)
            .where(ConnectionRecord.id == spec.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(lock_stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = connection_to_record(spec)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(connection_to_domain(record))
                existing.slug = spec.slug
                existing.name = spec.name
                existing.category = str(spec.category)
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
        except DuplicateEntityError as exc:
            if existing is not None:
                self._session.expire(existing)
            constraint = (exc.constraint_name or "").lower()
            if "pkey" in constraint or constraint.endswith("_id"):
                return Result.fail(
                    ConflictError(
                        code="DUPLICATE_CONNECTION_ID",
                        message=f"A connection with id '{spec.id}' already exists.",
                        remediation_hint="Let ConnectionSpec.create() allocate a fresh ID.",
                    )
                )
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_CONNECTION_SLUG",
                    message=f"A connection with slug '{spec.slug}' already exists.",
                    remediation_hint="Choose a unique connection slug.",
                )
            )
        except DatabaseError as exc:
            if existing is not None:
                self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="CONNECTION_PERSISTENCE_FAILED",
                    message=f"Failed to persist connection '{spec.slug}': {exc}",
                    remediation_hint="Verify all connection fields satisfy schema constraints.",
                )
            )

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        lock_stmt = (
            select(ConnectionRecord)
            .where(ConnectionRecord.id == connection_id.strip())
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(lock_stmt)).scalar_one_or_none()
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
        id_stmt = (
            select(ConnectionEntityRecord)
            .where(ConnectionEntityRecord.id == entity.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(id_stmt)).scalar_one_or_none()
        if existing is None:
            stmt = (
                select(ConnectionEntityRecord)
                .where(
                    ConnectionEntityRecord.connection_id == entity.connection_id,
                    ConnectionEntityRecord.source_entity_name == entity.source_entity_name,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            existing = (await self._session.execute(stmt)).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = connection_entity_to_record(entity)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(connection_entity_to_domain(record))
                existing.canonical_entity_type = str(entity.canonical_entity_type)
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
            if existing is not None:
                self._session.expire(existing)
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Parent connection '{entity.connection_id}' does not exist.",
                    remediation_hint="Create the parent connection before adding sync entities.",
                )
            )
        except DuplicateEntityError:
            if existing is not None:
                self._session.expire(existing)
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
        except DatabaseError as exc:
            if existing is not None:
                self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="CONNECTION_ENTITY_PERSISTENCE_FAILED",
                    message=f"Failed to persist entity '{entity.source_entity_name}': {exc}",
                    remediation_hint="Verify all entity configuration fields satisfy schema constraints.",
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
        ts_err = require_aware_utc(synced_at_utc, "synced_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        if isinstance(records_synced_delta, bool) or records_synced_delta < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_RECORDS_SYNCED_DELTA",
                    message="records_synced_delta must be a non-negative integer.",
                    remediation_hint="Pass a non-negative records_synced_delta count.",
                )
            )
        stmt = (
            update(ConnectionEntityRecord)
            .where(ConnectionEntityRecord.id == entity_id.strip())
            .values(
                checkpoint_cursor=checkpoint_cursor,
                total_records_synced=ConnectionEntityRecord.total_records_synced
                + records_synced_delta,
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
        lock_stmt = (
            select(ConnectionEntityRecord)
            .where(ConnectionEntityRecord.id == entity_id.strip())
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(lock_stmt)).scalar_one_or_none()
        if existing is None:
            return Result.ok(False)
        async with self._session.begin_nested(), intercept_db_errors():
            await self._session.delete(existing)
            await self._session.flush()
        return Result.ok(True)


class SqlAlchemySyncRunRepository(SyncRunRepositoryPort, SyncRunQueryPort):
    """PostgreSQL repository for connection entity sync execution history."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        lock_stmt = (
            select(SyncRunRecord)
            .where(SyncRunRecord.id == run.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing = (await self._session.execute(lock_stmt)).scalar_one_or_none()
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
            if existing is not None:
                self._session.expire(existing)
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"ConnectionEntity '{run.connection_entity_id}' does not exist.",
                    remediation_hint="Verify connection_entity_id before saving SyncRun.",
                )
            )
        except DatabaseError as exc:
            if existing is not None:
                self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="SYNC_RUN_PERSISTENCE_FAILED",
                    message=f"Failed to persist SyncRun '{run.id}': {exc}",
                    remediation_hint="Verify SyncRun fields satisfy schema constraints.",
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

    async def get_correlation_id_by_workflow_id(self, temporal_workflow_id: str) -> str | None:
        clean = temporal_workflow_id.strip()
        if not clean:
            return None
        stmt = (
            select(SyncRunRecord.correlation_id)
            .where(SyncRunRecord.temporal_workflow_id == clean)
            .order_by(desc(SyncRunRecord.started_at_utc), desc(SyncRunRecord.id))
            .limit(1)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()


class SqlAlchemyOAuth2TokenRepository(OAuth2TokenStorePort):
    """PostgreSQL-backed cross-pod OAuth2 token store using advisory + row locks."""

    def __init__(self, session: AsyncSession, *, cipher: TokenCipherPort) -> None:
        self._session = session
        self._cipher = cipher

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        clean_id = connection_id.strip()
        if not clean_id:
            return None
        stmt = (
            select(ConnectionOAuthTokenRecord)
            .where(ConnectionOAuthTokenRecord.connection_id == clean_id)
            .execution_options(populate_existing=True)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        if row is None:
            return None
        mapped = oauth2_token_to_domain(row, cipher=self._cipher)
        if mapped.is_err:
            logger.error(
                "oauth2_cached_token_decrypt_failed",
                connection_id=clean_id,
                error_code=mapped.unwrap_err().code,
            )
            return None
        return mapped.unwrap()

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        clean_id = connection_id.strip()
        if not clean_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTION_ID",
                    message="connection_id must be non-empty for OAuth2 token coordination.",
                    remediation_hint="Provide a valid connection_id.",
                )
            )
        advisory_lock_key = f"oauth2_refresh:{clean_id}"
        await self._session.execute(
            select(func.pg_advisory_xact_lock(func.hashtextextended(advisory_lock_key, 0)))
        )

        parent_stmt = select(ConnectionRecord.id).where(ConnectionRecord.id == clean_id)
        parent_id = (await self._session.execute(parent_stmt)).scalar_one_or_none()
        if parent_id is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{clean_id}' does not exist.",
                    remediation_hint="Verify the connection exists before refreshing OAuth2 tokens.",
                )
            )

        token_stmt = (
            select(ConnectionOAuthTokenRecord)
            .where(ConnectionOAuthTokenRecord.connection_id == clean_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        existing_row = (await self._session.execute(token_stmt)).scalar_one_or_none()
        current_token: OAuth2TokenRecord | None = None
        if existing_row is not None:
            mapped = oauth2_token_to_domain(existing_row, cipher=self._cipher)
            if mapped.is_ok:
                current_token = mapped.unwrap()
            else:
                logger.error(
                    "oauth2_locked_token_decrypt_failed",
                    connection_id=clean_id,
                    error_code=mapped.unwrap_err().code,
                )

        refreshed_res = await refresher(current_token)
        if refreshed_res.is_err:
            return Result.fail(refreshed_res.unwrap_err())

        new_token = refreshed_res.unwrap()
        if current_token is not None and new_token == current_token:
            return Result.ok(new_token)
        if len(new_token.token_type) > 32:
            return Result.fail(
                ValidationError(
                    code="INVALID_OAUTH2_TOKEN_TYPE",
                    message="OAuth2 token_type exceeds maximum length of 32 characters.",
                    remediation_hint="Verify the identity provider token_type response.",
                )
            )
        access_ct = self._cipher.encrypt(new_token.access_token)
        refresh_ct = (
            self._cipher.encrypt(new_token.refresh_token)
            if new_token.refresh_token is not None
            else None
        )
        upsert_stmt = (
            pg_insert(ConnectionOAuthTokenRecord)
            .values(
                id=generate_id(ConnectionsIdPrefix.OAUTH_TOKEN),
                connection_id=clean_id,
                access_token_ciphertext=access_ct,
                refresh_token_ciphertext=refresh_ct,
                token_type=new_token.token_type,
                expires_at_utc=new_token.expires_at_utc.astimezone(UTC),
                updated_at_utc=new_token.updated_at_utc.astimezone(UTC),
            )
            .on_conflict_do_update(
                constraint="uq_connection_oauth_tokens_connection_id",
                set_={
                    "access_token_ciphertext": access_ct,
                    "refresh_token_ciphertext": refresh_ct,
                    "token_type": new_token.token_type,
                    "expires_at_utc": new_token.expires_at_utc.astimezone(UTC),
                    "updated_at_utc": new_token.updated_at_utc.astimezone(UTC),
                },
            )
        )
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                await self._session.execute(upsert_stmt)
                await self._session.flush()
        except ForeignKeyViolationError:
            if existing_row is not None:
                self._session.expire(existing_row)
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{clean_id}' was deleted during OAuth2 token refresh.",
                    remediation_hint="Recreate the connection before refreshing OAuth2 tokens.",
                )
            )
        except DatabaseError as exc:
            if existing_row is not None:
                self._session.expire(existing_row)
            return Result.fail(
                ValidationError(
                    code="OAUTH2_TOKEN_PERSISTENCE_FAILED",
                    message=f"Failed to persist OAuth2 token for connection '{clean_id}': {exc}",
                    remediation_hint="Verify OAuth2 token fields satisfy schema constraints.",
                )
            )
        if existing_row is not None:
            self._session.expire(existing_row)
        return Result.ok(new_token)

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        clean_id = connection_id.strip()
        if not clean_id:
            return Result.ok(False)
        stmt = (
            delete(ConnectionOAuthTokenRecord)
            .where(ConnectionOAuthTokenRecord.connection_id == clean_id)
            .returning(ConnectionOAuthTokenRecord.connection_id)
        )
        async with self._session.begin_nested(), intercept_db_errors():
            deleted_id = (await self._session.execute(stmt)).scalar_one_or_none()
            await self._session.flush()
        return Result.ok(deleted_id is not None)


class DatabaseProviderConnectionRepository(ConnectionRepositoryPort):
    """Session-per-operation ConnectionRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_connections()
        )

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_by_id(connection_id)
        )

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_by_slug(slug)
        )

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).save_connection(spec)
        )

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).delete_connection(connection_id)
        )

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_entities(connection_id)
        )

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).list_all_entities()
        )

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).get_entity_by_id(entity_id)
        )

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return await run_db_write_result(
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
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyConnectionRepository(s).record_entity_sync_progress(
                entity_id=entity_id,
                checkpoint_cursor=checkpoint_cursor,
                records_synced_delta=records_synced_delta,
                synced_at_utc=synced_at_utc,
            ),
        )

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConnectionRepository(s).delete_entity(entity_id)
        )


class DatabaseProviderSyncRunRepository(SyncRunRepositoryPort, SyncRunQueryPort):
    """Session-per-operation SyncRunRepositoryPort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemySyncRunRepository(s).get_run_by_id(run_id)
        )

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemySyncRunRepository(s).save_run(run)
        )

    async def list_runs_by_connection(
        self,
        connection_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).list_runs_by_connection(
                connection_id, limit=limit, offset=offset
            ),
        )

    async def list_runs_by_entity(
        self,
        connection_entity_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[SyncRun, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).list_runs_by_entity(
                connection_entity_id, limit=limit, offset=offset
            ),
        )

    async def list_active_runs_by_entity(
        self,
        connection_entity_id: str,
    ) -> tuple[SyncRun, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).list_active_runs_by_entity(
                connection_entity_id
            ),
        )

    async def count_runs_by_connection(self, connection_id: str) -> int:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).count_runs_by_connection(connection_id),
        )

    async def get_correlation_id_by_workflow_id(self, temporal_workflow_id: str) -> str | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemySyncRunRepository(s).get_correlation_id_by_workflow_id(
                temporal_workflow_id
            ),
        )


class DatabaseProviderOAuth2TokenRepository(OAuth2TokenStorePort):
    """Session-per-operation OAuth2TokenStorePort backed by SessionProviderPort."""

    def __init__(self, db_provider: SessionProviderPort, *, cipher: TokenCipherPort) -> None:
        self._db = db_provider
        self._cipher = cipher

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        return await run_db_read(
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
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).refresh_under_lock(
                connection_id, refresher
            ),
        )

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyOAuth2TokenRepository(s, cipher=self._cipher).delete_token(
                connection_id
            ),
        )
