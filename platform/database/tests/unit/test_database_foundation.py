"""Unit tests for single-tenant PostgreSQL database foundation, interceptors, and UoW."""

from __future__ import annotations

from collections.abc import Generator, Sequence

import pytest
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction

from integrena_database import (
    Base,
    BaseSqlAlchemyUnitOfWork,
    DatabaseConfigurationError,
    DatabaseError,
    DatabaseProvider,
    DuplicateEntityError,
    ForeignKeyViolationError,
    PostgresErrorCodes,
    SqlAlchemyBulkRecordIngestor,
    SqlAlchemyMeterAssetRepository,
    build_maintenance_dsn,
    extract_database_name,
    intercept_db_errors,
    is_postgres_dsn,
    normalize_to_asyncpg,
    normalize_to_standard_postgres,
    pgbouncer_transaction_connect_args,
    rewrite_dsn_to_test_db,
    validate_sql_identifier,
)
from integrena_database.bulk_ingestor import build_staging_copy_ddl, build_staging_table_name
from integrena_database.interceptors import extract_postgres_error_metadata


class _FakeDriverError(Exception):
    def __init__(self, sqlstate: str, constraint_name: str | None = None) -> None:
        super().__init__(sqlstate)
        self.sqlstate = sqlstate
        self.constraint_name = constraint_name


class _FakePgCodeError(Exception):
    def __init__(self, pgcode: str, constraint_name: str | None = None) -> None:
        super().__init__(pgcode)
        self.pgcode = pgcode
        self.constraint_name = constraint_name


@pytest.mark.unit
def test_dsn_utilities_normalize_postgres_urls() -> None:
    raw = "postgresql://integrena:secret@localhost:5432/integrena"
    assert is_postgres_dsn(raw) is True
    assert is_postgres_dsn("") is False
    assert is_postgres_dsn("://bad-url") is False
    assert is_postgres_dsn("mysql://localhost/db") is False
    asyncpg_dsn = normalize_to_asyncpg(raw)
    assert asyncpg_dsn == "postgresql+asyncpg://integrena:secret@localhost:5432/integrena"
    assert normalize_to_asyncpg("") == ""
    assert normalize_to_asyncpg(asyncpg_dsn) == asyncpg_dsn
    assert normalize_to_standard_postgres(asyncpg_dsn) == raw
    assert normalize_to_standard_postgres(raw) == raw
    assert normalize_to_standard_postgres("") == ""
    assert normalize_to_standard_postgres("mysql://localhost/db") == "mysql://localhost/db"
    assert extract_database_name(raw) == "integrena"
    assert extract_database_name("") == ""
    assert rewrite_dsn_to_test_db("") == ""
    assert rewrite_dsn_to_test_db(raw).endswith("/integrena_test")
    assert rewrite_dsn_to_test_db(rewrite_dsn_to_test_db(raw)).endswith("/integrena_test")
    assert build_maintenance_dsn("") == ""
    assert build_maintenance_dsn(raw).endswith("/postgres")
    assert pgbouncer_transaction_connect_args()["statement_cache_size"] == 0


@pytest.mark.unit
def test_extract_postgres_error_metadata_handles_pgcode_nested_cause() -> None:
    inner = _FakePgCodeError(PostgresErrorCodes.UNIQUE_VIOLATION.value, "uq_nested")
    wrapper = RuntimeError("wrapped")
    wrapper.__cause__ = inner
    assert extract_postgres_error_metadata(wrapper) == ("23505", "uq_nested")
    assert extract_postgres_error_metadata(RuntimeError("plain")) == (None, None)
    direct = _FakePgCodeError(PostgresErrorCodes.FOREIGN_KEY_VIOLATION.value, "fk_direct")
    assert extract_postgres_error_metadata(direct) == ("23503", "fk_direct")
    wrapper_with_code = _FakeDriverError("23505", None)
    wrapper_with_code.__cause__ = _FakePgCodeError("23505", "uq_from_cause")
    assert extract_postgres_error_metadata(wrapper_with_code) == ("23505", "uq_from_cause")


@pytest.mark.unit
def test_rewrite_dsn_rejects_missing_database_name() -> None:
    with pytest.raises(ValueError, match="missing a database name"):
        rewrite_dsn_to_test_db("postgresql://integrena:secret@localhost:5432/")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_database_provider_creates_postgres_engine() -> None:
    provider = DatabaseProvider.from_url(
        "postgresql://integrena:local@localhost:5432/integrena",
        statement_cache_size=0,
        server_settings={"search_path": "public"},
    )
    async with provider.session() as sess:
        assert isinstance(sess, AsyncSession)
    await provider.close()

    default_provider = DatabaseProvider.from_url(
        "postgresql://integrena:local@localhost:5432/integrena",
    )
    await default_provider.close()


@pytest.mark.unit
def test_database_provider_rejects_invalid_urls() -> None:
    with pytest.raises(DatabaseConfigurationError):
        DatabaseProvider.from_url("")
    with pytest.raises(DatabaseConfigurationError):
        DatabaseProvider.from_url("sqlite+aiosqlite:///local.db")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_intercept_db_errors_translates_unique_violation() -> None:
    orig = _FakeDriverError(PostgresErrorCodes.UNIQUE_VIOLATION.value, "uq_meter_serial")
    with pytest.raises(DuplicateEntityError) as exc_info:
        async with intercept_db_errors():
            raise IntegrityError("INSERT", {}, orig)
    assert exc_info.value.constraint_name == "uq_meter_serial"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_intercept_db_errors_translates_fk_violations() -> None:
    fk_orig = _FakeDriverError(PostgresErrorCodes.FOREIGN_KEY_VIOLATION.value, "fk_job")
    with pytest.raises(ForeignKeyViolationError) as fk_exc:
        async with intercept_db_errors():
            raise IntegrityError("INSERT", {}, fk_orig)
    assert fk_exc.value.constraint_name == "fk_job"

    other_orig = _FakeDriverError("23514", "ck_batch_zero_loss")
    with pytest.raises(DatabaseError):
        async with intercept_db_errors():
            raise IntegrityError("UPDATE", {}, other_orig)


@pytest.mark.unit
def test_validate_sql_identifier_rejects_injection() -> None:
    assert validate_sql_identifier("meter_assets") == "meter_assets"
    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        validate_sql_identifier("meter_assets; DROP TABLE outages")


class _StubTx(AsyncSessionTransaction):
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    def __await__(self) -> Generator[None, None, AsyncSessionTransaction]:
        if False:
            yield None
        return self


class _StubUowSession(AsyncSession):
    def __init__(self, *, already_in_tx: bool = False, fail_commit: bool = False) -> None:
        self._in_tx = already_in_tx
        self._fail_commit = fail_commit
        self.begun = False
        self.flushed = False
        self.committed = False
        self.rolled_back = False

    def in_transaction(self) -> bool:
        return self._in_tx

    def begin(self) -> AsyncSessionTransaction:
        self.begun = True
        self._in_tx = True
        return _StubTx(self)

    async def flush(self, objects: Sequence[object] | None = None) -> None:
        self.flushed = True

    async def commit(self) -> None:
        if self._fail_commit:
            raise RuntimeError("commit failed")
        self.committed = True
        self._in_tx = False

    async def rollback(self) -> None:
        self.rolled_back = True
        self._in_tx = False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_unit_of_work_manages_transaction_lifecycle() -> None:
    s1 = _StubUowSession()
    uow = BaseSqlAlchemyUnitOfWork(s1)
    async with uow:
        await uow.commit()
    assert s1.begun and s1.flushed and s1.committed and not s1.rolled_back

    s2 = _StubUowSession()
    uow2 = BaseSqlAlchemyUnitOfWork(s2)
    async with uow2:
        pass
    assert s2.rolled_back is True

    s3 = _StubUowSession(already_in_tx=True, fail_commit=True)
    uow3 = BaseSqlAlchemyUnitOfWork(s3)
    with pytest.raises(RuntimeError, match="commit failed"):
        async with uow3:
            await uow3.commit()
    assert s3.rolled_back is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_meter_asset_repository_rejects_unbounded_pagination_limit() -> None:
    repo = SqlAlchemyMeterAssetRepository(_StubUowSession())
    with pytest.raises(ValueError, match="limit must be between"):
        await repo.list_current_by_hes("zonos", limit=0)
    with pytest.raises(ValueError, match="limit must be between"):
        await repo.list_current_by_hes("zonos", limit=50_000)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_bulk_ingestor_validates_batch_inputs() -> None:
    ingestor = SqlAlchemyBulkRecordIngestor(_StubUowSession())
    assert await ingestor.ingest_batch(table_name="outages", columns=["id"], records=[]) == 0
    with pytest.raises(ValueError, match="columns must be non-empty"):
        await ingestor.ingest_batch(table_name="outages", columns=[], records=[("ig_out_1",)])

    staging = build_staging_table_name("outages")
    assert staging.startswith("_stage_outages_")
    assert len(staging) <= 63
    create_sql, insert_sql, drop_sql = build_staging_copy_ddl(
        safe_schema="public",
        safe_table="outages",
        staging_table=staging,
        safe_columns=("id", "meter_serial"),
    )
    assert f'CREATE TEMP TABLE "{staging}"' in create_sql
    assert 'INSERT INTO "public"."outages"' in insert_sql
    assert f'DROP TABLE IF EXISTS "{staging}"' == drop_sql


@pytest.mark.unit
def test_orm_metadata_defines_phase1_schema_constraints() -> None:
    expected = {
        "meter_assets",
        "batch_manifests",
        "extraction_jobs",
        "extraction_slices",
        "delivery_ledger",
        "outages",
        "audit_log",
        "trace_events",
        "replay_ledger",
    }
    assert expected.issubset(set(Base.metadata.tables.keys()))
    constraint_names = {c.name for c in Base.metadata.tables["batch_manifests"].constraints}
    assert "ck_batch_zero_loss" in constraint_names
