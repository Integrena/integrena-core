"""Focused SRP unit tests for ParquetSilverQueryAdapter Silver, Quarantine, and Bronze reads."""

from __future__ import annotations

from datetime import UTC, datetime

import pyarrow as pa
import pytest

from energy.api.adapters import ParquetSilverQueryAdapter
from energy.logic.vee.ports import (
    QuarantineQueryFilter,
    SilverQueryFilter,
)
from energy.logic.vee.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    table_to_parquet_bytes,
)

from ._energy_fakes import FakeObjectStorage, silver_parquet_bytes


@pytest.mark.unit
async def test_parquet_silver_query_adapter_reads_silver_quarantine_snippets() -> None:
    now = datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    quarantine_table = pa.table(
        {
            "batch_id": ["ig_bat_exp_1"],
            "original_batch_id": ["ig_bat_exp_1"],
            "hes_vendor": ["landis_gyr"],
            "hes_endpoint_key": ["lg-north-hes"],
            "bronze_uri": ["bronze/landis_gyr/raw.csv"],
            "row_index": [0],
            "meter_serial": ["LG-100001"],
            "service_point_id": ["SP-100001"],
            "profile_type": ["LOAD_PROFILE"],
            "obis_code": ["1-0:1.8.0"],
            "raw_captured_at": ["2026-06-01T00:15:00Z"],
            "raw_measured_at": ["2026-06-01T00:15:00Z"],
            "interval_minutes": [15],
            "raw_value": ["-5.0"],
            "unit": ["kWh"],
            "revision": [1],
            "status_word": [0],
            "reading_reason": [1],
            "data_source": [1],
            "voltage_v": [240.0],
            "vendor_quality_flag": ["VALID"],
            "reason_code": ["NEGATIVE_CONSUMPTION_VALUE"],
            "reason_detail": ["Negative consumption"],
            "remediation_hint": ["Inspect negative reading"],
            "raw_byte_offset": [0],
            "raw_byte_length": [40],
            "quarantined_at_utc": [now],
        },
        schema=QUARANTINE_READINGS_SCHEMA,
    )
    storage = FakeObjectStorage(
        {
            "silver/landis_gyr/good.parquet": silver_parquet_bytes(),
            "quarantine/landis_gyr/good.parquet": table_to_parquet_bytes(quarantine_table),
            "bronze/landis_gyr/raw.csv": b"LG-100001,12.5,kWh\n",
        }
    )
    adapter = ParquetSilverQueryAdapter(object_storage=storage)

    page = await adapter.query_silver(
        ("silver/landis_gyr/good.parquet", "silver/landis_gyr/missing.parquet"),
        SilverQueryFilter(
            meter_serial="LG-100001",
            obis_code="1-0:1.8.0",
            source_batch_id="ig_bat_exp_1",
            limit=10,
            offset=0,
        ),
    )
    assert page.is_ok
    assert page.unwrap().num_rows == 1

    q_page = await adapter.query_quarantine(
        ("quarantine/landis_gyr/good.parquet", "quarantine/landis_gyr/missing.parquet"),
        QuarantineQueryFilter(
            meter_serial="LG-100001",
            reason_code="NEGATIVE_CONSUMPTION_VALUE",
            limit=10,
            offset=0,
        ),
    )
    assert q_page.is_ok
    assert q_page.unwrap().num_rows == 1

    snippet = await adapter.fetch_raw_bronze_snippet(
        bronze_uri="bronze/landis_gyr/raw.csv",
        raw_byte_offset=0,
        raw_byte_length=18,
    )
    assert snippet.is_ok
    assert "LG-100001" in snippet.unwrap()


@pytest.mark.unit
async def test_parquet_silver_query_adapter_handles_corrupt_or_empty_parquet() -> None:
    storage = FakeObjectStorage(
        {
            "silver/landis_gyr/corrupt.parquet": b"not-parquet-bytes",
            "quarantine/landis_gyr/corrupt.parquet": b"not-parquet-bytes",
        }
    )
    adapter = ParquetSilverQueryAdapter(object_storage=storage)

    bad = await adapter.query_silver(("silver/landis_gyr/corrupt.parquet",), SilverQueryFilter())
    assert bad.is_err

    bad_q = await adapter.query_quarantine(
        ("quarantine/landis_gyr/corrupt.parquet",), QuarantineQueryFilter()
    )
    assert bad_q.is_err

    empty_page = await adapter.query_silver((), SilverQueryFilter())
    assert empty_page.is_ok
    assert empty_page.unwrap().num_rows == 0

    empty_q = await adapter.query_quarantine((), QuarantineQueryFilter())
    assert empty_q.is_ok
    assert empty_q.unwrap().num_rows == 0
