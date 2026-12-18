"""Shared row-locked upsert helper and error translators for CIM master-data repositories."""

from __future__ import annotations

from collections.abc import Callable

from sqlalchemy import Select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from seedwork import ConflictError, DomainError, Result, ValidationError

SERIAL_CHUNK_SIZE = 5000


def concurrent_conflict(entity: str, key: str) -> ConflictError:
    """Build deterministic conflict error for concurrent master-data business-key races."""
    return ConflictError(
        code="CONCURRENT_MASTER_DATA_CONFLICT",
        message=f"Concurrent {entity} upsert conflict for business key '{key}'.",
        remediation_hint="Retry the sync page so the upsert serializes cleanly.",
    )


def invalid_lineage_ref(entity: str, key: str) -> ValidationError:
    """Build validation error when lineage FKs point to missing connection or raw-event rows."""
    return ValidationError(
        code="INVALID_LINEAGE_REFERENCE",
        message=f"{entity} '{key}' references a non-existent source_connection_id or source_event_id.",
        remediation_hint="Verify parent connection and raw event audit records exist.",
    )


async def upsert_by_business_key[TRecord, TDomain](
    *,
    session: AsyncSession,
    lock_stmt: Select[TRecord],
    entity_name: str,
    business_key: str,
    new_record: Callable[[], TRecord],
    apply_fields: Callable[[TRecord], None],
    to_domain: Callable[[TRecord], TDomain],
) -> Result[TDomain, DomainError]:
    """Perform a SELECT FOR UPDATE + nested SAVEPOINT upsert for a natural business key."""
    existing = (await session.execute(lock_stmt)).scalar_one_or_none()
    try:
        async with session.begin_nested(), intercept_db_errors():
            if existing is None:
                record = new_record()
                apply_fields(record)
                session.add(record)
                await session.flush()
                return Result.ok(to_domain(record))
            apply_fields(existing)
            await session.flush()
            return Result.ok(to_domain(existing))
    except DuplicateEntityError:
        return Result.fail(concurrent_conflict(entity_name, business_key))
    except ForeignKeyViolationError:
        return Result.fail(invalid_lineage_ref(entity_name, business_key))
