"""Explicit SQLAlchemy Data Mapper repository for global_entity_map."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import Select, select
from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider, run_db_read, run_db_write_result
from database.exceptions import DatabaseError, DuplicateEntityError
from database.interceptors import intercept_db_errors
from entity_map.domain import GlobalEntityMapEntry
from entity_map.models import GlobalEntityMapRecord
from entity_map.ports import GlobalEntityMapRepositoryPort
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)


def gem_entry_to_domain(record: GlobalEntityMapRecord) -> GlobalEntityMapEntry:
    return GlobalEntityMapEntry(
        id=record.id,
        entity_type=record.entity_type,
        canonical_id=record.canonical_id,
        external_system=record.external_system,
        external_id=record.external_id,
        last_synced_hash=record.last_synced_hash,
        last_synced_at_utc=record.last_synced_at_utc,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def gem_entry_to_record(entry: GlobalEntityMapEntry) -> GlobalEntityMapRecord:
    return GlobalEntityMapRecord(
        id=entry.id,
        entity_type=str(entry.entity_type),
        canonical_id=entry.canonical_id,
        external_system=entry.external_system,
        external_id=entry.external_id,
        last_synced_hash=entry.last_synced_hash,
        last_synced_at_utc=entry.last_synced_at_utc,
        created_at_utc=entry.created_at_utc,
        updated_at_utc=entry.updated_at_utc,
    )


def build_gem_by_external_stmt(
    *, entity_type: str, external_system: str, external_id: str
) -> Select[GlobalEntityMapRecord]:
    return select(GlobalEntityMapRecord).where(
        GlobalEntityMapRecord.entity_type == str(entity_type).strip().upper(),
        GlobalEntityMapRecord.external_system == external_system.strip().lower(),
        GlobalEntityMapRecord.external_id == external_id.strip(),
    )


def build_gem_by_canonical_stmt(
    *, entity_type: str, canonical_id: str, external_system: str
) -> Select[GlobalEntityMapRecord]:
    return select(GlobalEntityMapRecord).where(
        GlobalEntityMapRecord.entity_type == str(entity_type).strip().upper(),
        GlobalEntityMapRecord.canonical_id == canonical_id.strip(),
        GlobalEntityMapRecord.external_system == external_system.strip().lower(),
    )


def build_gem_list_stmt(*, entity_type: str, canonical_id: str) -> Select[GlobalEntityMapRecord]:
    return (
        select(GlobalEntityMapRecord)
        .where(
            GlobalEntityMapRecord.entity_type == str(entity_type).strip().upper(),
            GlobalEntityMapRecord.canonical_id == canonical_id.strip(),
        )
        .order_by(GlobalEntityMapRecord.external_system.asc())
    )


def build_gem_insert_stmt(entry: GlobalEntityMapEntry) -> PgInsert:
    return (
        pg_insert(GlobalEntityMapRecord)
        .values(
            id=entry.id,
            entity_type=str(entry.entity_type),
            canonical_id=entry.canonical_id,
            external_system=entry.external_system,
            external_id=entry.external_id,
            last_synced_hash=entry.last_synced_hash,
            last_synced_at_utc=entry.last_synced_at_utc,
            created_at_utc=entry.created_at_utc,
            updated_at_utc=entry.updated_at_utc,
        )
        .on_conflict_do_nothing(index_elements=["entity_type", "canonical_id", "external_system"])
    )


def build_lock_gem_stmt(
    *, entity_type: str, canonical_id: str, external_system: str
) -> Select[GlobalEntityMapRecord]:
    return (
        select(GlobalEntityMapRecord)
        .where(
            GlobalEntityMapRecord.entity_type == str(entity_type).strip().upper(),
            GlobalEntityMapRecord.canonical_id == canonical_id.strip(),
            GlobalEntityMapRecord.external_system == external_system.strip().lower(),
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_gem_upsert(
    existing: GlobalEntityMapRecord, entry: GlobalEntityMapEntry
) -> DomainError | None:
    if existing.external_id != entry.external_id:
        return ConflictError(
            code="GEM_EXTERNAL_ID_IMMUTABLE",
            message=(
                f"GEM mapping for ({entry.entity_type}, {entry.canonical_id}, "
                f"{entry.external_system}) is already bound to external_id "
                f"'{existing.external_id}' and cannot be silently overwritten with "
                f"'{entry.external_id}'."
            ),
            remediation_hint="Use reassign_external_id() for an audited cross-system ID reassignment.",
        )
    if entry.updated_at_utc < existing.updated_at_utc:
        return ConflictError(
            code="STALE_GEM_UPDATE",
            message=(
                f"Incoming GEM entry updated_at_utc ({entry.updated_at_utc.isoformat()}) "
                f"precedes persisted state ({existing.updated_at_utc.isoformat()})."
            ),
            remediation_hint="Discard stale out-of-order GEM sync updates.",
        )
    return None


def apply_gem_sync_update(existing: GlobalEntityMapRecord, entry: GlobalEntityMapEntry) -> None:
    if entry.last_synced_hash is not None:
        existing.last_synced_hash = entry.last_synced_hash
        existing.last_synced_at_utc = entry.last_synced_at_utc
    existing.updated_at_utc = entry.updated_at_utc


def apply_gem_reassignment(
    existing: GlobalEntityMapRecord, reassigned: GlobalEntityMapEntry
) -> None:
    existing.external_id = reassigned.external_id
    existing.last_synced_hash = reassigned.last_synced_hash
    existing.last_synced_at_utc = reassigned.last_synced_at_utc
    existing.updated_at_utc = reassigned.updated_at_utc


def gem_conflict_error(
    *,
    entity_type: str,
    external_system: str,
    external_id: str,
    constraint_name: str | None = None,
) -> DomainError:
    return ConflictError(
        code="GEM_CONFLICT",
        message=(
            f"GEM external_id '{external_id}' for '{external_system}' "
            f"({entity_type}) violates '{constraint_name or 'unique'}' "
            "and is already mapped to another canonical entity."
        ),
        remediation_hint="Inspect global_entity_map for conflicting cross-system ID assignments.",
    )


def gem_not_found_error(
    *, entity_type: str, canonical_id: str, external_system: str
) -> DomainError:
    return NotFoundError(
        code="GEM_NOT_FOUND",
        message=f"No GEM mapping found for ({entity_type}, {canonical_id}, {external_system}).",
        remediation_hint="Create the initial GEM mapping via upsert() before reassigning.",
    )


class SqlAlchemyGlobalEntityMapRepository(GlobalEntityMapRepositoryPort):
    """PostgreSQL repository for the Global Entity Map (GEM) crosswalk table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def resolve_canonical_id(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        stmt = build_gem_by_external_stmt(
            entity_type=entity_type,
            external_system=external_system,
            external_id=external_id,
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else gem_entry_to_domain(record)

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        stmt = build_gem_by_canonical_stmt(
            entity_type=entity_type,
            canonical_id=canonical_id,
            external_system=external_system,
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else gem_entry_to_domain(record)

    async def list_for_canonical(
        self,
        *,
        entity_type: str,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        stmt = build_gem_list_stmt(entity_type=entity_type, canonical_id=canonical_id)
        rows = (await self._session.execute(stmt)).scalars().all()
        return [gem_entry_to_domain(row) for row in rows]

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        insert_stmt = build_gem_insert_stmt(entry).returning(GlobalEntityMapRecord)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                inserted = (await self._session.scalars(insert_stmt)).one_or_none()
        except DuplicateEntityError as exc:
            return Result.fail(
                gem_conflict_error(
                    entity_type=entry.entity_type,
                    external_system=entry.external_system,
                    external_id=entry.external_id,
                    constraint_name=exc.constraint_name,
                )
            )
        if inserted is not None:
            return Result.ok(gem_entry_to_domain(inserted))

        stmt = build_lock_gem_stmt(
            entity_type=entry.entity_type,
            canonical_id=entry.canonical_id,
            external_system=entry.external_system,
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                TransientError(
                    code="GEM_UPSERT_RACE",
                    message=f"Conflicting GEM '{entry.canonical_id}' vanished during lock acquisition.",
                    remediation_hint="Retry GEM operation.",
                )
            )
        err = validate_gem_upsert(existing, entry)
        if err is not None:
            return Result.fail(err)

        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_gem_sync_update(existing, entry)
                await self._session.flush()
        except DatabaseError as exc:
            self._session.expire(existing)
            return Result.fail(
                ValidationError(
                    code="GEM_PERSISTENCE_FAILED",
                    message=f"Failed to update GEM entry '{entry.canonical_id}': {exc}",
                    remediation_hint="Verify GEM fields satisfy schema constraints.",
                )
            )
        return Result.ok(gem_entry_to_domain(existing))

    async def reassign_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        stmt = build_lock_gem_stmt(
            entity_type=entity_type,
            canonical_id=canonical_id,
            external_system=external_system,
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                gem_not_found_error(
                    entity_type=entity_type,
                    canonical_id=canonical_id,
                    external_system=external_system,
                )
            )
        reassigned_res = gem_entry_to_domain(existing).with_reassigned_external_id(
            new_external_id=new_external_id,
            updated_at_utc=updated_at_utc,
        )
        if reassigned_res.is_err:
            return reassigned_res
        reassigned = reassigned_res.unwrap()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_gem_reassignment(existing, reassigned)
                await self._session.flush()
        except DuplicateEntityError as exc:
            return Result.fail(
                gem_conflict_error(
                    entity_type=reassigned.entity_type,
                    external_system=reassigned.external_system,
                    external_id=reassigned.external_id,
                    constraint_name=exc.constraint_name,
                )
            )
        return Result.ok(gem_entry_to_domain(existing))


class DatabaseProviderGlobalEntityMapRepository(GlobalEntityMapRepositoryPort):
    """Session-per-operation GlobalEntityMapRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: DatabaseProvider) -> None:
        self._db = db_provider

    async def resolve_canonical_id(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).resolve_canonical_id(
                entity_type=entity_type,
                external_system=external_system,
                external_id=external_id,
            ),
        )

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).resolve_external_id(
                entity_type=entity_type,
                canonical_id=canonical_id,
                external_system=external_system,
            ),
        )

    async def list_for_canonical(
        self,
        *,
        entity_type: str,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).list_for_canonical(
                entity_type=entity_type,
                canonical_id=canonical_id,
            ),
        )

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyGlobalEntityMapRepository(s).upsert(entry)
        )

    async def reassign_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyGlobalEntityMapRepository(s).reassign_external_id(
                entity_type=entity_type,
                canonical_id=canonical_id,
                external_system=external_system,
                new_external_id=new_external_id,
                updated_at_utc=updated_at_utc,
            ),
        )
