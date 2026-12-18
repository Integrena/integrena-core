"""Unit tests for ParquetQuarantineQueryAdapter bomb protection, corrupt input, and row fallback."""

from __future__ import annotations

import io

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from energy.api.adapters import ParquetQuarantineQueryAdapter

from ._energy_fakes import FakeObjectStorage


@pytest.mark.unit
async def test_quarantine_adapter_rejects_corrupt_parquet_oversized_bomb() -> None:
    table = pa.table(
        {"meter_serial": ["M-1", "M-2"], "reason_code": ["PARSE_FAILURE", "PARSE_FAILURE"]}
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    storage = FakeObjectStorage(
        {
            "q/corrupt.parquet": b"not-a-parquet-file",
            "q/big.parquet": buf.getvalue(),
        }
    )
    adapter = ParquetQuarantineQueryAdapter(object_storage=storage, max_uncompressed_bytes=4)
    corrupt_res = await adapter.query_quarantine_rows(
        batch_id="ig_bat_1",
        quarantine_uri="q/corrupt.parquet",
    )
    assert corrupt_res.is_err
    assert corrupt_res.unwrap_err().code == "QUARANTINE_READ_ERROR"

    bomb_res = await adapter.query_quarantine_rows(
        batch_id="ig_bat_1",
        quarantine_uri="q/big.parquet",
    )
    assert bomb_res.is_err
    assert bomb_res.unwrap_err().code == "PARQUET_BOMB_DETECTED"

    bad_limit = await adapter.query_quarantine_rows(
        batch_id="ig_bat_1",
        quarantine_uri="q/big.parquet",
        limit=0,
    )
    assert bad_limit.is_err
    assert bad_limit.unwrap_err().code == "INVALID_PAGINATION"


@pytest.mark.unit
async def test_quarantine_adapter_falls_back_per_row_to_raw_captured_at() -> None:
    table = pa.table(
        {
            "meter_serial": ["M-1", "M-2"],
            "reason_code": ["PARSE_FAILURE", "PARSE_FAILURE"],
            "raw_measured_at": ["2026-06-01T00:00:00Z", None],
            "raw_captured_at": ["2026-06-01T00:01:00Z", "2026-06-01T00:16:00Z"],
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    adapter = ParquetQuarantineQueryAdapter(
        object_storage=FakeObjectStorage({"q/fallback.parquet": buf.getvalue()})
    )
    res = await adapter.query_quarantine_rows(
        batch_id="ig_bat_fb",
        quarantine_uri="q/fallback.parquet",
        limit=10,
        offset=0,
    )
    assert res.is_ok
    page = res.unwrap()
    assert page.total_count == 2
    assert page.rows[0].interval_start_utc == "2026-06-01T00:00:00Z"
    assert page.rows[1].interval_start_utc == "2026-06-01T00:16:00Z"
