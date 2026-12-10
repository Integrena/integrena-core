"""Narrow integration tests for SqlAlchemyConnectionRepository and SqlAlchemySyncRunRepository."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionTestStatus,
    HesVendor,
    MeterAsset,
    MeterStatus,
    OAuth2TokenRecord,
    SyncMode,
    SyncRun,
    SyncRunStatus,
    SyncTriggerType,
)
from energy_store import (
    SqlAlchemyConnectionRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyOAuth2TokenRepository,
    SqlAlchemyOpsReadRepository,
    SqlAlchemySyncRunRepository,
)
from seedwork import DomainError, InternalError, Result


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_connection_repository_crud_lifecycle_pg(
    db_session: AsyncSession,
) -> None:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    now = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)

    spec = ConnectionSpec.create(
        slug="pg-test-sap-isu",
        name="PG Test SAP IS-U",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-pg.utility.internal/api",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_pg_oauth",
        now_utc=now,
    ).unwrap()
    saved = (await conn_repo.save_connection(spec)).unwrap()
    assert (await conn_repo.get_by_id(saved.id)) is not None
    assert (await conn_repo.get_by_slug("pg-test-sap-isu")) is not None
    all_conns = await conn_repo.list_connections()
    assert any(c.id == saved.id for c in all_conns)

    updated = (
        await conn_repo.save_connection(
            replace(
                saved,
                last_tested_at_utc=now,
                last_test_status=ConnectionTestStatus.HEALTHY,
            )
        )
    ).unwrap()
    assert updated.last_test_status is ConnectionTestStatus.HEALTHY

    entity = ConnectionEntityConfig.create(
        connection_id=saved.id,
        source_entity_name="MeterAssets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
        now_utc=now,
    ).unwrap()
    saved_entity = (await conn_repo.save_entity(entity)).unwrap()
    fetched_entity = await conn_repo.get_entity_by_id(saved_entity.id)
    assert fetched_entity is not None
    assert fetched_entity.source_entity_name == "MeterAssets"
    assert len(await conn_repo.list_entities(saved.id)) == 1
    assert any(e.id == saved_entity.id for e in await conn_repo.list_all_entities())

    prog = (
        await conn_repo.record_entity_sync_progress(
            entity_id=saved_entity.id,
            checkpoint_cursor="cur-pg-1",
            records_synced_delta=7,
            synced_at_utc=now,
        )
    ).unwrap()
    assert prog.total_records_synced == 7
    assert prog.checkpoint_cursor == "cur-pg-1"

    assert (await conn_repo.delete_entity(saved_entity.id)).unwrap() is True
    assert (await conn_repo.delete_connection(saved.id)).unwrap() is True
    assert await conn_repo.get_by_id(saved.id) is None


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sync_run_repository_lifecycle_pg(
    db_session: AsyncSession,
) -> None:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    run_repo = SqlAlchemySyncRunRepository(db_session)
    now = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)

    spec = (
        await conn_repo.save_connection(
            ConnectionSpec.create(
                slug="pg-test-sync-run-conn",
                name="PG Sync Run Conn",
                category=ConnectionCategory.ERP,
                vendor="sap_isu",
                protocol=ConnectionProtocol.REST,
                endpoint_url="https://sap-runs.utility.internal/api",
                now_utc=now,
            ).unwrap()
        )
    ).unwrap()
    entity = (
        await conn_repo.save_entity(
            ConnectionEntityConfig.create(
                connection_id=spec.id,
                source_entity_name="MeterAssets",
                canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
                sync_mode=SyncMode.MANUAL,
                now_utc=now,
            ).unwrap()
        )
    ).unwrap()

    run = SyncRun.queued(
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.MANUAL,
        correlation_id="corr-pg-sync-1",
        temporal_workflow_id="wf-pg-sync-1",
        now_utc=now,
    )
    saved_run = (await run_repo.save_run(run)).unwrap()
    assert (await run_repo.get_run_by_id(saved_run.id)) is not None

    completed = saved_run.mark_completed(
        records_fetched=5,
        records_synced=5,
        records_failed=0,
        completed_at_utc=now,
    )
    final_run = (await run_repo.save_run(completed)).unwrap()
    assert final_run.status is SyncRunStatus.COMPLETED
    runs = await run_repo.list_runs_by_connection(spec.id)
    assert len(runs) == 1
    assert await run_repo.count_runs_by_connection(spec.id) == 1


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_ops_read_repository_escapes_ilike_wildcards_pg(
    db_session: AsyncSession,
) -> None:
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)
    now = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)

    literal_underscore = MeterAsset(
        id="ig_mtr_ilike_1",
        meter_serial="MTR_EXACT_1",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg-west",
        hes_device_id="dev-ilike-1",
        service_point_id="SP_EXACT_1",
        iana_timezone="UTC",
        status=MeterStatus.ACTIVE,
        effective_from_utc=now,
    )
    non_underscore = MeterAsset(
        id="ig_mtr_ilike_2",
        meter_serial="MTRXEXACTX1",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg-west",
        hes_device_id="dev-ilike-2",
        service_point_id="SPXEXACTX1",
        iana_timezone="UTC",
        status=MeterStatus.ACTIVE,
        effective_from_utc=now,
    )
    assert (await meter_repo.upsert_scd2(literal_underscore)).is_ok
    assert (await meter_repo.upsert_scd2(non_underscore)).is_ok

    matched = await read_repo.list_meter_assets(query="MTR_EXACT_")
    assert [m.meter_serial for m in matched] == ["MTR_EXACT_1"]
    assert await read_repo.count_meter_assets(query="MTR_EXACT_") == 1


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_oauth2_token_repository_advisory_lock_upsert_rotation_pg(
    db_session: AsyncSession,
) -> None:
    class _PrefixCipher:
        def encrypt(self, plaintext: str) -> str:
            return f"v1:{plaintext}"

        def decrypt(self, ciphertext: str) -> Result[str, DomainError]:
            if not ciphertext.startswith("v1:"):
                return Result.fail(
                    InternalError(
                        code="TOKEN_DECRYPT_FAILED",
                        message="invalid prefix",
                        remediation_hint="retry",
                    )
                )
            return Result.ok(ciphertext.removeprefix("v1:"))

    conn_repo = SqlAlchemyConnectionRepository(db_session)
    token_repo = SqlAlchemyOAuth2TokenRepository(db_session, cipher=_PrefixCipher())
    now = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

    async def _return_ok(rec: OAuth2TokenRecord) -> Result[OAuth2TokenRecord, DomainError]:
        return Result.ok(rec)

    missing_res = await token_repo.refresh_under_lock(
        "ig_con_nonexistent",
        lambda _curr: _return_ok(
            OAuth2TokenRecord(
                connection_id="ig_con_nonexistent",
                access_token="tok-0",
                expires_at_utc=now + timedelta(hours=1),
                updated_at_utc=now,
            )
        ),
    )
    assert missing_res.is_err
    assert missing_res.unwrap_err().code == "CONNECTION_NOT_FOUND"

    spec = ConnectionSpec.create(
        slug="oauth2-pg-test",
        name="OAuth2 PG Test",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-oauth2.utility.internal/api",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="sap_oauth2_secret",
        now_utc=now,
    ).unwrap()
    await conn_repo.save_connection(spec)
    assert await token_repo.get_token(spec.id) is None

    async def _first_insert(
        current: OAuth2TokenRecord | None,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        assert current is None
        return Result.ok(
            OAuth2TokenRecord(
                connection_id=spec.id,
                access_token="tok-1",
                refresh_token="rt-1",
                expires_at_utc=now + timedelta(hours=1),
                updated_at_utc=now,
            )
        )

    first = await token_repo.refresh_under_lock(spec.id, _first_insert)
    assert first.is_ok
    cached_1 = await token_repo.get_token(spec.id)
    assert cached_1 is not None
    assert cached_1.access_token == "tok-1"
    assert cached_1.refresh_token == "rt-1"

    async def _rotate(
        current: OAuth2TokenRecord | None,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        assert current is not None
        assert current.refresh_token == "rt-1"
        return Result.ok(
            OAuth2TokenRecord(
                connection_id=spec.id,
                access_token="tok-2",
                refresh_token="rt-2",
                expires_at_utc=now + timedelta(hours=2),
                updated_at_utc=now + timedelta(minutes=50),
            )
        )

    rotated = await token_repo.refresh_under_lock(spec.id, _rotate)
    assert rotated.is_ok
    cached_2 = await token_repo.get_token(spec.id)
    assert cached_2 is not None
    assert cached_2.access_token == "tok-2"
    assert cached_2.refresh_token == "rt-2"

    del_res = await token_repo.delete_token(spec.id)
    assert del_res.is_ok and del_res.unwrap() is True
    assert await token_repo.get_token(spec.id) is None
