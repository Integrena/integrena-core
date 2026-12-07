"""Unit tests for ported single-tenant database foundation, interceptors, and ClickHouse OLAP."""

from __future__ import annotations

import json
from collections.abc import Generator, Sequence

import httpx
import pytest
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction

from integrena_runtime.db import (
    Base,
    BaseSqlAlchemyUnitOfWork,
    ClickHouseHttpAdapter,
    DatabaseConfigurationError,
    DatabaseError,
    DatabaseProvider,
    DuplicateEntityError,
    ForeignKeyViolationError,
    OlapConnectionError,
    OlapQueryError,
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


class _FakeDriverError(Exception):
    def __init__(self, sqlstate: str, constraint_name: str | None = None) -> None:
        super().__init__(sqlstate)
        self.sqlstate = sqlstate
        self.constraint_name = constraint_name


def test_dsn_utilities_normalize_postgres_urls() -> None:
    raw = "postgresql://integrena:secret@localhost:5432/integrena"
    assert is_postgres_dsn(raw) is True
    assert is_postgres_dsn("") is False
    assert is_postgres_dsn("mysql://localhost/db") is False
    assert (
        normalize_to_asyncpg(raw)
        == "postgresql+asyncpg://integrena:secret@localhost:5432/integrena"
    )
    assert normalize_to_standard_postgres(normalize_to_asyncpg(raw)) == raw
    assert extract_database_name(raw) == "integrena"
    assert rewrite_dsn_to_test_db(raw).endswith("/integrena_test")
    assert rewrite_dsn_to_test_db(rewrite_dsn_to_test_db(raw)).endswith("/integrena_test")
    assert build_maintenance_dsn(raw).endswith("/postgres")
    assert pgbouncer_transaction_connect_args()["statement_cache_size"] == 0


def test_rewrite_dsn_rejects_missing_database_name() -> None:
    with pytest.raises(ValueError, match="missing a database name"):
        rewrite_dsn_to_test_db("postgresql://integrena:secret@localhost:5432/")


@pytest.mark.asyncio
async def test_database_provider_creates_postgres_engine() -> None:
    provider = DatabaseProvider.from_url(
        "postgresql://integrena:local@localhost:5432/integrena",
        statement_cache_size=0,
        server_settings={"search_path": "public"},
    )
    await provider.close()


def test_database_provider_rejects_invalid_urls() -> None:
    with pytest.raises(DatabaseConfigurationError):
        DatabaseProvider.from_url("")
    with pytest.raises(DatabaseConfigurationError):
        DatabaseProvider.from_url("sqlite+aiosqlite:///local.db")


@pytest.mark.asyncio
async def test_intercept_db_errors_translates_unique_violation() -> None:
    orig = _FakeDriverError(PostgresErrorCodes.UNIQUE_VIOLATION.value, "uq_meter_serial")
    with pytest.raises(DuplicateEntityError) as exc_info:
        async with intercept_db_errors():
            raise IntegrityError("INSERT", {}, orig)
    assert exc_info.value.constraint_name == "uq_meter_serial"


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


@pytest.mark.asyncio
async def test_meter_asset_repository_rejects_unbounded_pagination_limit() -> None:
    repo = SqlAlchemyMeterAssetRepository(_StubUowSession())
    with pytest.raises(ValueError, match="limit must be between"):
        await repo.list_current_by_hes("zonos", limit=0)
    with pytest.raises(ValueError, match="limit must be between"):
        await repo.list_current_by_hes("zonos", limit=50_000)


@pytest.mark.asyncio
async def test_bulk_ingestor_validates_batch_inputs() -> None:
    ingestor = SqlAlchemyBulkRecordIngestor(_StubUowSession())
    assert await ingestor.ingest_batch(table_name="outages", columns=["id"], records=[]) == 0
    with pytest.raises(ValueError, match="columns must be non-empty"):
        await ingestor.ingest_batch(table_name="outages", columns=[], records=[("ig_out_1",)])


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


@pytest.mark.asyncio
async def test_clickhouse_http_adapter_executes_queries_inserts() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/ping":
            return httpx.Response(200, text="Ok.\n")
        if request.url.params.get("default_format") == "JSON":
            return httpx.Response(
                200,
                content=json.dumps({"data": [{"meter_serial": "MTR-1", "kwh": 12.5}]}).encode(),
            )
        return httpx.Response(200, text="")

    client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    adapter = ClickHouseHttpAdapter(
        endpoint_url="http://clickhouse.local:8123",
        database="integrena",
        user="app",
        password="pw",
        client=client,
    )
    assert await adapter.ping() is True
    rows = await adapter.execute_query(
        "SELECT * FROM silver_readings WHERE meter_serial = {serial:String}",
        params={"serial": "MTR-1"},
    )
    assert rows == [{"meter_serial": "MTR-1", "kwh": 12.5}]
    assert await adapter.insert_batch("silver_readings", []) == 0
    assert await adapter.insert_batch("silver_readings", [{"meter_serial": "MTR-1"}]) == 1
    await adapter.insert_arrow_stream("silver_readings", b"")
    await adapter.insert_arrow_stream("silver_readings", b"ARROW1\x00\x00")
    await adapter.close()
    await client.aclose()


@pytest.mark.asyncio
async def test_clickhouse_http_adapter_surfaces_transport_errors() -> None:
    def _err_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/ping":
            raise httpx.ConnectError("refused")
        return httpx.Response(500, text="syntax error")

    client = httpx.AsyncClient(transport=httpx.MockTransport(_err_handler))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)
    assert await adapter.ping() is False
    with pytest.raises(OlapQueryError):
        await adapter.execute_query("BAD SQL")
    with pytest.raises(OlapQueryError):
        await adapter.insert_batch("silver_readings", [{"a": 1}])
    with pytest.raises(OlapQueryError):
        await adapter.insert_arrow_stream("silver_readings", b"ARROW1")

    def _conn_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    conn_client = httpx.AsyncClient(transport=httpx.MockTransport(_conn_handler))
    conn_adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=conn_client)
    with pytest.raises(OlapConnectionError):
        await conn_adapter.execute_query("SELECT 1")
    with pytest.raises(OlapConnectionError):
        await conn_adapter.insert_batch("silver_readings", [{"a": 1}])
    with pytest.raises(OlapConnectionError):
        await conn_adapter.insert_arrow_stream("silver_readings", b"ARROW1")
    await client.aclose()
    await conn_client.aclose()
