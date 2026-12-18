"""100% domain-agnostic async PostgreSQL engine, DeclarativeBase, UoW, Bulk Ingestor & interceptors."""

from database.base import Base, utc_now
from database.bulk_ingestor import (
    BulkRecordIngestorPort,
    BulkScalarValue,
    SqlAlchemyBulkRecordIngestor,
    validate_sql_identifier,
)
from database.constants import (
    MAX_PG_IDENTIFIER_LENGTH,
    PartitionCadence,
    PartitionDetachStatus,
)
from database.exceptions import (
    DatabaseConfigurationError,
    DatabaseError,
    DuplicateEntityError,
    ForeignKeyViolationError,
)
from database.interceptors import (
    PostgresErrorCodes,
    extract_postgres_error_metadata,
    intercept_db_errors,
)
from database.ports import SessionProviderPort
from database.provider import DatabaseProvider, get_async_engine
from database.runners import run_db_read, run_db_write_result
from database.uow import BaseSqlAlchemyUnitOfWork
from database.utils import (
    build_maintenance_dsn,
    extract_database_name,
    is_postgres_dsn,
    normalize_to_asyncpg,
    normalize_to_standard_postgres,
    pgbouncer_transaction_connect_args,
    rewrite_dsn_to_test_db,
)

__all__ = [
    "MAX_PG_IDENTIFIER_LENGTH",
    "Base",
    "BaseSqlAlchemyUnitOfWork",
    "BulkRecordIngestorPort",
    "BulkScalarValue",
    "DatabaseConfigurationError",
    "DatabaseError",
    "DatabaseProvider",
    "DuplicateEntityError",
    "ForeignKeyViolationError",
    "PartitionCadence",
    "PartitionDetachStatus",
    "PostgresErrorCodes",
    "SessionProviderPort",
    "SqlAlchemyBulkRecordIngestor",
    "build_maintenance_dsn",
    "extract_database_name",
    "extract_postgres_error_metadata",
    "get_async_engine",
    "intercept_db_errors",
    "is_postgres_dsn",
    "normalize_to_asyncpg",
    "normalize_to_standard_postgres",
    "pgbouncer_transaction_connect_args",
    "rewrite_dsn_to_test_db",
    "run_db_read",
    "run_db_write_result",
    "utc_now",
    "validate_sql_identifier",
]
