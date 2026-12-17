"""Narrow PostgreSQL integration tests for DatabaseProvider connection and raw-event stores."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest
from sqlalchemy import text

from audit import DatabaseProviderRawEventRepository, RawEventAudit
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    DatabaseProviderConnectionRepository,
    DatabaseProviderSyncRunRepository,
    SyncMode,
    SyncRun,
    SyncTriggerType,
)
from database import DatabaseProvider
from energy_canonical import CanonicalSyncEntityType, ConnectionCategory, EnergyIdPrefix
from seedwork import generate_id


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_database_provider_connection_stores_pg(
    db_provider: DatabaseProvider,
) -> None:
    conn_store = DatabaseProviderConnectionRepository(db_provider)
    run_store = DatabaseProviderSyncRunRepository(db_provider)
    raw_store = DatabaseProviderRawEventRepository(db_provider)
    tag = generate_id(EnergyIdPrefix.BATCH_MANIFEST)[-10:]
    now = datetime.now(UTC)

    spec = ConnectionSpec.create(
        slug=f"api-pg-{tag}",
        name=f"API PG Conn {tag}",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url=f"https://sap-{tag}.utility.internal/api",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref=f"sap_key_{tag}",
        now_utc=now,
    ).unwrap()
    raw_payload = f'{{"tag":"{tag}"}}'.encode()
    raw_event = RawEventAudit.received(
        source_system="sap_isu",
        event_type="webhook.push",
        payload_sha256=hashlib.sha256(raw_payload).hexdigest(),
        payload_bytes=len(raw_payload),
        request_payload_json={"tag": tag},
        external_dedup_key=f"dedup-{tag}",
        received_at_utc=now,
    ).unwrap()

    saved_conn_id: str | None = None
    try:
        saved_conn = (await conn_store.save_connection(spec)).unwrap()
        saved_conn_id = saved_conn.id
        assert (await conn_store.get_by_id(saved_conn.id)) is not None
        assert (await conn_store.get_by_slug(saved_conn.slug)) is not None
        assert any(c.id == saved_conn.id for c in await conn_store.list_connections())

        entity = ConnectionEntityConfig.create(
            connection_id=saved_conn.id,
            source_entity_name="MeterAssets",
            canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
            sync_mode=SyncMode.MANUAL,
            now_utc=now,
        ).unwrap()
        saved_entity = (await conn_store.save_entity(entity)).unwrap()
        assert (await conn_store.get_entity_by_id(saved_entity.id)) is not None
        assert len(await conn_store.list_entities(saved_conn.id)) == 1
        assert any(e.id == saved_entity.id for e in await conn_store.list_all_entities())

        prog = await conn_store.record_entity_sync_progress(
            entity_id=saved_entity.id,
            checkpoint_cursor="cur-api-1",
            records_synced_delta=4,
            synced_at_utc=now,
        )
        assert prog.is_ok
        assert prog.unwrap().total_records_synced == 4

        missing_prog = await conn_store.record_entity_sync_progress(
            entity_id="ig_ent_missing_rollback",
            checkpoint_cursor="cur-x",
            records_synced_delta=1,
            synced_at_utc=now,
        )
        assert missing_prog.is_err

        run = SyncRun.queued(
            connection_entity_id=saved_entity.id,
            trigger_type=SyncTriggerType.MANUAL,
            correlation_id=f"corr-run-{tag}",
            temporal_workflow_id=f"wf-run-{tag}",
            now_utc=now,
        )
        saved_run = (await run_store.save_run(run)).unwrap()
        assert (await run_store.get_run_by_id(saved_run.id)) is not None
        assert len(await run_store.list_runs_by_connection(saved_conn.id)) == 1
        assert await run_store.count_runs_by_connection(saved_conn.id) == 1

        saved_raw = (await raw_store.save(raw_event)).unwrap()
        assert (await raw_store.get_by_id(saved_raw.id)) is not None
        assert (await raw_store.get_by_sha256(saved_raw.payload_sha256)) is not None
        assert (
            await raw_store.get_by_dedup_key(
                source_system="sap_isu",
                event_type="webhook.push",
                external_dedup_key=f"dedup-{tag}",
            )
            is not None
        )

        assert (await conn_store.delete_entity(saved_entity.id)).unwrap() is True
        assert (await conn_store.delete_connection(saved_conn.id)).unwrap() is True
        saved_conn_id = None
    finally:
        async with db_provider.session() as cleanup:
            if saved_conn_id is not None:
                await cleanup.execute(
                    text("DELETE FROM connections WHERE id = :cid"), {"cid": saved_conn_id}
                )
            await cleanup.execute(
                text("DELETE FROM raw_event_audit WHERE id = :rid"), {"rid": raw_event.id}
            )
            await cleanup.commit()
