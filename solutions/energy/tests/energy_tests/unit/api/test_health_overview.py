"""Unit tests for GetHealthOverviewUseCase 24-hour interval completeness calculation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.api.application import GetHealthOverviewUseCase
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
)

from ._energy_fakes import InMemoryEnergyOpsStore


@pytest.mark.unit
async def test_health_overview_returns_none_completeness_for_inflight_received_batches() -> None:
    now = datetime.now(UTC)
    pending = BatchManifest(
        id="ig_bat_pending",
        hes_vendor="itron",
        hes_endpoint_key="itron-1",
        bronze_uri="bronze/p.xml",
        bronze_sha256="a" * 64,
        bronze_bytes=12,
        raw_row_count=500,
        valid_row_count=0,
        quarantined_row_count=0,
        duplicate_row_count=0,
        status=BatchStatus.RECEIVED,
        received_at_utc=now - timedelta(minutes=5),
    )
    overview = (
        await GetHealthOverviewUseCase(
            ops_store=InMemoryEnergyOpsStore(batches=(pending,)),
            utility_id="acme",
            env="local",
            clock=lambda: now,
        ).execute()
    ).unwrap()
    assert overview.raw_rows_24h == 500
    assert overview.interval_completeness_pct is None


@pytest.mark.unit
async def test_health_overview_computes_completeness_from_normalized_batches() -> None:
    now = datetime.now(UTC)
    normalized = BatchManifest(
        id="ig_bat_norm",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-1",
        bronze_uri="bronze/n.xml",
        bronze_sha256="b" * 64,
        bronze_bytes=64,
        raw_row_count=100,
        valid_row_count=95,
        quarantined_row_count=5,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now - timedelta(minutes=15),
        normalized_at_utc=now - timedelta(minutes=10),
    )
    overview = (
        await GetHealthOverviewUseCase(
            ops_store=InMemoryEnergyOpsStore(batches=(normalized,)),
            utility_id="acme",
            env="local",
            clock=lambda: now,
        ).execute()
    ).unwrap()
    assert overview.raw_rows_24h == 100
    assert overview.valid_rows_24h == 95
    assert overview.quarantined_rows_24h == 5
    assert overview.interval_completeness_pct == 95.0


@pytest.mark.unit
async def test_health_overview_rejects_naive_clock() -> None:
    res = await GetHealthOverviewUseCase(
        ops_store=InMemoryEnergyOpsStore(),
        utility_id="acme",
        env="local",
        clock=lambda: datetime(2026, 4, 1, 12, 0, 0),
    ).execute()
    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"
