"""High-velocity PostgreSQL binary COPY bulk record ingestor(single-tenant)."""

from __future__ import annotations

import re
import secrets
from collections.abc import Sequence
from datetime import date, datetime
from datetime import time as dt_time
from decimal import Decimal
from typing import Final, Protocol
from uuid import UUID

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database.constants import MAX_PG_IDENTIFIER_LENGTH

logger = structlog.get_logger(__name__)

_PG_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
BulkScalarValue = (
    str | int | float | bool | bytes | Decimal | date | datetime | dt_time | UUID | None
)


def validate_sql_identifier(identifier: str) -> str:
    """Strictly validate a schema, table, or column identifier against SQL injection."""
    if (
        not identifier
        or len(identifier) > MAX_PG_IDENTIFIER_LENGTH
        or _PG_IDENTIFIER_RE.match(identifier) is None
    ):
        raise ValueError(f"Unsafe SQL identifier: '{identifier}'")
    return identifier


def build_staging_table_name(safe_table: str) -> str:
    """Generate a bounded PostgreSQL temp staging table name (<= 63 chars)."""
    safe_base = validate_sql_identifier(safe_table)[:47]
    return f"_stage_{safe_base}_{secrets.token_hex(4)}"


def build_staging_copy_ddl(
    *,
    safe_schema: str,
    safe_table: str,
    staging_table: str,
    safe_columns: Sequence[str],
) -> tuple[str, str, str]:
    """Build validated CREATE TEMP TABLE, INSERT..SELECT, and DROP TABLE DDL statements."""
    cols_clause = ", ".join(f'"{c}"' for c in safe_columns)
    create_sql = (
        f'CREATE TEMP TABLE "{staging_table}" '
        f'(LIKE "{safe_schema}"."{safe_table}" INCLUDING DEFAULTS) ON COMMIT DROP'
    )
    insert_sql = (
        f'INSERT INTO "{safe_schema}"."{safe_table}" ({cols_clause}) '
        f'SELECT {cols_clause} FROM "{staging_table}" '
        "ON CONFLICT DO NOTHING"
    )
    drop_sql = f'DROP TABLE IF EXISTS "{staging_table}"'
    return create_sql, insert_sql, drop_sql


class BulkRecordIngestorPort(Protocol):
    """Abstract capability Port for high-throughput micro-batch persistence."""

    async def ingest_batch(
        self,
        *,
        table_name: str,
        columns: Sequence[str],
        records: Sequence[Sequence[BulkScalarValue]],
        schema_name: str = "public",
    ) -> int: ...


class SqlAlchemyBulkRecordIngestor(BulkRecordIngestorPort):
    """Streams bulk tuples over asyncpg binary COPY inside the active deployment cell transaction."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def ingest_batch(
        self,
        *,
        table_name: str,
        columns: Sequence[str],
        records: Sequence[Sequence[BulkScalarValue]],
        schema_name: str = "public",
    ) -> int:
        safe_schema = validate_sql_identifier(schema_name)
        safe_table = validate_sql_identifier(table_name)
        safe_columns = [validate_sql_identifier(col) for col in columns]

        if not records:
            logger.debug(
                "bulk_record_batch_skipped_empty",
                schema_name=safe_schema,
                table_name=safe_table,
            )
            return 0
        if not safe_columns:
            raise ValueError("columns must be non-empty for bulk ingestion")

        sa_conn = await self._session.connection()
        raw_conn = await sa_conn.get_raw_connection()
        driver_conn = raw_conn.driver_connection
        if driver_conn is None:
            raise RuntimeError("Underlying asyncpg driver connection is unavailable")

        if safe_schema == "pg_temp":
            await driver_conn.copy_records_to_table(
                safe_table,
                records=records,
                columns=safe_columns,
                schema_name=safe_schema,
            )
        else:
            staging_table = build_staging_table_name(safe_table)
            create_sql, insert_sql, drop_sql = build_staging_copy_ddl(
                safe_schema=safe_schema,
                safe_table=safe_table,
                staging_table=staging_table,
                safe_columns=safe_columns,
            )
            async with self._session.begin_nested():
                await self._session.execute(text(create_sql))
                await driver_conn.copy_records_to_table(
                    staging_table,
                    records=records,
                    columns=safe_columns,
                    schema_name="pg_temp",
                )
                await self._session.execute(text(insert_sql))
                await self._session.execute(text(drop_sql))
        row_count = len(records)
        logger.info(
            "bulk_record_batch_ingested",
            schema_name=safe_schema,
            table_name=safe_table,
            row_count=row_count,
        )
        return row_count


__all__ = [
    "BulkRecordIngestorPort",
    "BulkScalarValue",
    "SqlAlchemyBulkRecordIngestor",
    "validate_sql_identifier",
]
