"""Narrow integration tests against real PostgreSQL 16 inside nested SAVEPOINT rollbacks."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from integrena_canonical import BatchManifest, HesVendor, MeterAsset
from integrena_runtime import (
    DatabaseProvider,
    ExecuteReplayCommandDTO,
    ReplayStage,
    ReplayStatus,
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyReplayLedgerRepository,
    SqlAlchemyTraceRepository,
    TraceEvent,
    UniversalReplayCoordinator,
)


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    """Yield an AsyncSession wrapped in a rolled-back outer transaction + SAVEPOINT."""
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
            outer_tx = await connection.begin()
            session = AsyncSession(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield session
            finally:
                await session.close()
                await outer_tx.rollback()
    finally:
        await provider.close()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_meter_asset_repository_scd2_swap_preserves_historical_window(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterAssetRepository(db_session)
    v1 = MeterAsset.create(
        meter_serial="MTR-SWAP-001",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-V1",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 10, 1, 0, 0, tzinfo=UTC),
        service_point_id="SP-100",
        multiplier=Decimal("1.000000"),
    ).unwrap()
    assert (await repo.upsert_scd2(v1)).is_ok

    v2 = MeterAsset.create(
        meter_serial="MTR-SWAP-001",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-V2",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 10, 15, 0, 0, tzinfo=UTC),
        service_point_id="SP-100",
        multiplier=Decimal("2.000000"),
    ).unwrap()
    assert (await repo.upsert_scd2(v2)).is_ok

    current = await repo.get_current_by_serial("MTR-SWAP-001")
    assert current is not None
    assert current.hes_device_id == "DEV-V2"
    assert current.multiplier == Decimal("2.000000")

    oct_14 = await repo.get_effective_at("MTR-SWAP-001", datetime(2026, 10, 14, 12, 0, tzinfo=UTC))
    assert oct_14 is not None
    assert oct_14.hes_device_id == "DEV-V1"
    assert oct_14.is_current is False

    oct_15 = await repo.get_effective_at("MTR-SWAP-001", datetime(2026, 10, 15, 0, 0, tzinfo=UTC))
    assert oct_15 is not None
    assert oct_15.hes_device_id == "DEV-V2"

    by_hes = await repo.list_current_by_hes(HesVendor.ZONOS.value, "zonos_west")
    assert any(item.meter_serial == "MTR-SWAP-001" for item in by_hes)

    out_of_order = MeterAsset.create(
        meter_serial="MTR-SWAP-001",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-STALE",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 10, 10, 0, 0, tzinfo=UTC),
    ).unwrap()
    stale_res = await repo.upsert_scd2(out_of_order)
    assert stale_res.is_err
    assert stale_res.unwrap_err().code == "INVALID_SCD2_TRANSITION"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_batch_manifest_repository_enforces_zero_loss_constraint(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyBatchManifestRepository(db_session)
    received = BatchManifest.received(
        hes_vendor=HesVendor.LANDIS_GYR.value,
        hes_endpoint_key="lg_north",
        bronze_uri="s3://integrena-data/bronze/lg/batch.csv",
        bronze_sha256="c" * 64,
        bronze_bytes=2048,
        raw_row_count=100,
        received_at_utc=datetime(2026, 10, 31, 0, 0, tzinfo=UTC),
    ).unwrap()
    assert (await repo.save(received)).is_ok

    by_sha = await repo.get_by_bronze_sha256("c" * 64)
    assert by_sha is not None
    assert by_sha.id == received.id

    normalized = received.mark_normalized(
        silver_uri="s3://integrena-data/silver/lg/batch.parquet",
        quarantine_uri=None,
        valid_row_count=95,
        quarantined_row_count=3,
        duplicate_row_count=2,
        normalized_at_utc=datetime(2026, 10, 31, 0, 5, tzinfo=UTC),
    ).unwrap()
    assert (await repo.save(normalized)).is_ok

    loaded = await repo.get_by_id(received.id)
    assert loaded is not None
    assert loaded.valid_row_count == 95

    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            await db_session.execute(
                text("UPDATE batch_manifests SET valid_row_count = 10 WHERE id = :batch_id"),
                {"batch_id": received.id},
            )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_trace_repository_persists_multi_hop_lineage(
    db_session: AsyncSession,
) -> None:
    trace_repo = SqlAlchemyTraceRepository(db_session)
    root_evt = TraceEvent(
        id="ig_tev_pg_1",
        trace_id="ig_trc_root",
        correlation_id="MTR-PG-1",
        event_type="FAILED",
        actor="ami_worker",
    )
    replay_evt = TraceEvent(
        id="ig_tev_pg_2",
        trace_id="ig_trc_r1",
        parent_trace_id="ig_trc_root",
        original_trace_id="ig_trc_root",
        correlation_id="MTR-PG-1",
        event_type="COMPLETED",
        actor="replay_worker",
    )
    await trace_repo.save_all_trace_events([root_evt, replay_evt])

    lineage = await trace_repo.get_trace_lineage("ig_trc_r1")
    assert {item.trace_id for item in lineage} == {"ig_trc_root", "ig_trc_r1"}

    ledger_repo = SqlAlchemyReplayLedgerRepository(db_session)
    coordinator = UniversalReplayCoordinator(ledger_repo)
    assert (
        await coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id="ig_bat_pg",
                target_stage=ReplayStage.STAGE_2_QUARANTINE,
                actor="ops@utility.com",
                reason="Postgres narrow integration verification",
                idempotency_key="pg-idem-1",
            )
        )
    ).unwrap_err().code == "UNSUPPORTED_REPLAY_STAGE"
    assert await ledger_repo.get_by_idempotency_key("pg-idem-1") is None
    await ledger_repo.mark_status("missing_id", status=ReplayStatus.FAILED)
