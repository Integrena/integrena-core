"""Focused SRP unit tests for IntervalReadingEntityHandler Silver Parquet edge cases."""

from __future__ import annotations

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from connections import ConnectionProtocol, ConnectionSpec
from energy.api.application.data_explorer import (
    ListDataEntityRecordsQuery,
    ListDataEntityRecordsUseCase,
)
from energy.api.ports import DataExplorerEntityKey
from energy.entities.models import (
    BatchManifest,
    ConnectionCategory,
)
from energy.logic.vee.ports import (
    QuarantineQueryFilter,
    SilverQueryFilter,
    SilverQueryPage,
)
from seedwork import DomainError, Result, TransientError

from ._energy_fakes import InMemoryConnectionRepo, InMemoryEnergyOpsStore

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def _make_hes_conn() -> ConnectionSpec:
    return ConnectionSpec.create(
        slug="lg-hes-east",
        name="Landis+Gyr HES East",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.local",
        now_utc=_NOW,
    ).unwrap()


class _StubSilverQuery:
    def __init__(self, result: Result[SilverQueryPage, DomainError]) -> None:
        self._result = result

    async def query_silver(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[pa.Table, DomainError]:
        _ = (parquet_uris, query_filter)
        return Result.ok(pa.table({}))

    async def query_silver_page(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[SilverQueryPage, DomainError]:
        _ = (parquet_uris, query_filter)
        return self._result

    async def query_quarantine(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: QuarantineQueryFilter,
    ) -> Result[pa.Table, DomainError]:
        _ = (parquet_uris, query_filter)
        return Result.ok(pa.table({}))

    async def fetch_raw_bronze_snippet(
        self,
        *,
        bronze_uri: str,
        raw_byte_offset: int,
        raw_byte_length: int,
    ) -> Result[str, DomainError]:
        _ = (bronze_uri, raw_byte_offset, raw_byte_length)
        return Result.ok("")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_when_silver_query_missing() -> None:
    uc = ListDataEntityRecordsUseCase(ops_store=InMemoryEnergyOpsStore(), silver_query=None)

    res = await uc.execute(
        ListDataEntityRecordsQuery(entity_key=DataExplorerEntityKey.INTERVAL_READINGS)
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_when_connection_repo_missing() -> None:
    silver = _StubSilverQuery(
        Result.fail(TransientError(code="UNUSED", message="unused", remediation_hint="unused"))
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryEnergyOpsStore(),
        silver_query=silver,
        connection_repo=None,
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.INTERVAL_READINGS,
            connection_id="ig_con_1",
        )
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_when_connection_not_found() -> None:
    silver = _StubSilverQuery(
        Result.fail(TransientError(code="UNUSED", message="unused", remediation_hint="unused"))
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryEnergyOpsStore(),
        silver_query=silver,
        connection_repo=InMemoryConnectionRepo(),
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.INTERVAL_READINGS,
            connection_id="ig_con_missing",
        )
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_returns_empty_on_hes_vendor_mismatch() -> None:
    conn = _make_hes_conn()
    conn_repo = InMemoryConnectionRepo()
    conn_repo.connections[conn.id] = conn
    silver = _StubSilverQuery(
        Result.fail(TransientError(code="UNUSED", message="unused", remediation_hint="unused"))
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryEnergyOpsStore(),
        silver_query=silver,
        connection_repo=conn_repo,
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.INTERVAL_READINGS,
            connection_id=conn.id,
            hes_vendor="itron",
        )
    )

    assert res.is_ok
    assert res.unwrap().total_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_interval_readings_propagates_silver_query_error() -> None:
    batch = (
        BatchManifest.received(
            batch_id="ig_bat_err_1",
            hes_vendor="landis_gyr",
            hes_endpoint_key="ep-1",
            bronze_uri="bronze/lg/1.csv",
            bronze_sha256="a" * 64,
            bronze_bytes=10,
            raw_row_count=1,
            received_at_utc=_NOW,
        )
        .unwrap()
        .mark_processing()
        .unwrap()
        .mark_normalized(
            silver_uri="silver/lg/1.parquet",
            quarantine_uri=None,
            valid_row_count=1,
            quarantined_row_count=0,
            duplicate_row_count=0,
            normalized_at_utc=_NOW,
        )
        .unwrap()
    )
    silver = _StubSilverQuery(
        Result.fail(
            TransientError(
                code="SILVER_QUERY_FAILED",
                message="DuckDB unavailable",
                remediation_hint="Retry",
            )
        )
    )
    uc = ListDataEntityRecordsUseCase(
        ops_store=InMemoryEnergyOpsStore(batches=(batch,)),
        silver_query=silver,
    )

    res = await uc.execute(
        ListDataEntityRecordsQuery(entity_key=DataExplorerEntityKey.INTERVAL_READINGS)
    )

    assert res.is_err
    assert res.unwrap_err().code == "SILVER_QUERY_FAILED"
