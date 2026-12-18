"""Narrow PostgreSQL integration tests for platform/connections SyncRunQueryPort."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    DatabaseProviderConnectionRepository,
    DatabaseProviderSyncRunRepository,
    SqlAlchemyConnectionRepository,
    SqlAlchemySyncRunRepository,
    SyncMode,
    SyncRun,
    SyncStrategy,
    SyncTriggerType,
)
from database import DatabaseProvider


@pytest.mark.narrow_integration
async def test_sync_run_get_correlation_id_returns_latest_for_workflow_pg(
    db_session: AsyncSession,
) -> None:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    run_repo = SqlAlchemySyncRunRepository(db_session)
    now = datetime(2026, 6, 5, 10, 0, tzinfo=UTC)

    spec = ConnectionSpec.create(
        name="ERP Sync Source",
        slug="erp-sync-query-pg",
        category="ERP",
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://erp.example.com/api",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()
    assert (await conn_repo.save_connection(spec)).is_ok

    entity = ConnectionEntityConfig.create(
        connection_id=spec.id,
        source_entity_name="customers",
        canonical_entity_type="CUSTOMER",
        sync_mode=SyncMode.MANUAL,
        now_utc=now,
    ).unwrap()
    assert (await conn_repo.save_entity(entity)).is_ok

    older_run = SyncRun.queued(
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL,
        sync_strategy=SyncStrategy.INCREMENTAL,
        correlation_id="corr-sync-older",
        temporal_workflow_id="sync:erp-sync-query-pg:customers:run-1",
        now_utc=now - timedelta(minutes=5),
    )
    newer_run = SyncRun.queued(
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL,
        sync_strategy=SyncStrategy.INCREMENTAL,
        correlation_id="corr-sync-newer",
        temporal_workflow_id="sync:erp-sync-query-pg:customers:run-1",
        now_utc=now,
    )
    assert (await run_repo.save_run(older_run)).is_ok
    assert (await run_repo.save_run(newer_run)).is_ok

    found = await run_repo.get_correlation_id_by_workflow_id(
        "sync:erp-sync-query-pg:customers:run-1"
    )
    assert found == "corr-sync-newer"
    assert await run_repo.get_correlation_id_by_workflow_id("   ") is None
    assert await run_repo.get_correlation_id_by_workflow_id("sync:missing") is None


@pytest.mark.narrow_integration
async def test_sync_run_get_correlation_id_tie_breaks_by_id_desc_pg(
    db_session: AsyncSession,
) -> None:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    run_repo = SqlAlchemySyncRunRepository(db_session)
    same_ts = datetime(2026, 6, 5, 10, 30, tzinfo=UTC)

    spec = ConnectionSpec.create(
        name="ERP Tie Source",
        slug="erp-sync-tie-pg",
        category="ERP",
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://erp-tie.example.com/api",
        auth_type=ConnectionAuthType.NONE,
        now_utc=same_ts,
    ).unwrap()
    assert (await conn_repo.save_connection(spec)).is_ok

    entity = ConnectionEntityConfig.create(
        connection_id=spec.id,
        source_entity_name="invoices",
        canonical_entity_type="INVOICE",
        sync_mode=SyncMode.MANUAL,
        now_utc=same_ts,
    ).unwrap()
    assert (await conn_repo.save_entity(entity)).is_ok

    first_run = replace(
        SyncRun.queued(
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL,
            sync_strategy=SyncStrategy.INCREMENTAL,
            correlation_id="corr-sync-tie-first",
            temporal_workflow_id="sync:erp-sync-tie-pg:invoices:run-1",
            now_utc=same_ts,
        ),
        id="ig_run_tie_0001",
    )
    second_run = replace(
        SyncRun.queued(
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL,
            sync_strategy=SyncStrategy.INCREMENTAL,
            correlation_id="corr-sync-tie-second",
            temporal_workflow_id="sync:erp-sync-tie-pg:invoices:run-1",
            now_utc=same_ts,
        ),
        id="ig_run_tie_0002",
    )
    assert (await run_repo.save_run(first_run)).is_ok
    assert (await run_repo.save_run(second_run)).is_ok

    found = await run_repo.get_correlation_id_by_workflow_id("sync:erp-sync-tie-pg:invoices:run-1")
    assert found == "corr-sync-tie-second"


@pytest.mark.narrow_integration
async def test_database_provider_sync_run_get_correlation_id_pg(
    savepoint_db_provider: DatabaseProvider,
) -> None:
    dp_conn_repo = DatabaseProviderConnectionRepository(savepoint_db_provider)
    dp_run_repo = DatabaseProviderSyncRunRepository(savepoint_db_provider)
    now = datetime(2026, 6, 5, 11, 0, tzinfo=UTC)

    spec = ConnectionSpec.create(
        name="ERP DP Source",
        slug="erp-dp-sync-query-pg",
        category="ERP",
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://erp-dp.example.com/api",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()
    entity = ConnectionEntityConfig.create(
        connection_id=spec.id,
        source_entity_name="orders",
        canonical_entity_type="ORDER",
        sync_mode=SyncMode.MANUAL,
        now_utc=now,
    ).unwrap()
    run = SyncRun.queued(
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL,
        sync_strategy=SyncStrategy.FULL_REFRESH,
        correlation_id="corr-dp-sync-1",
        temporal_workflow_id="sync:erp-dp-sync-query-pg:orders:run-1",
        now_utc=now,
    )
    assert (await dp_conn_repo.save_connection(spec)).is_ok
    assert (await dp_conn_repo.save_entity(entity)).is_ok
    assert (await dp_run_repo.save_run(run)).is_ok

    found = await dp_run_repo.get_correlation_id_by_workflow_id(
        "sync:erp-dp-sync-query-pg:orders:run-1"
    )
    assert found == "corr-dp-sync-1"
