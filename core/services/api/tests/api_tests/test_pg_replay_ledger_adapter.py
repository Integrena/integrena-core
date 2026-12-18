"""Narrow PostgreSQL integration tests for DatabaseProviderReplayLedgerAdapter."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest

from api.adapters import DatabaseProviderReplayLedgerAdapter
from database import DatabaseProvider
from replay import REPLAY_ID_PREFIX, ReplayAuditRecord, ReplayStage, ReplayStatus, ReplayTargetType
from seedwork import generate_id

from ._pg_savepoint import savepoint_db_provider


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_database_provider_replay_ledger_adapter_lifecycle_pg(
    db_provider: DatabaseProvider,
) -> None:
    async with savepoint_db_provider(db_provider) as sp_provider:
        adapter = DatabaseProviderReplayLedgerAdapter(db_provider=sp_provider)
        tag = generate_id(REPLAY_ID_PREFIX)[-10:]
        replay_id = generate_id(REPLAY_ID_PREFIX)
        idem_key = f"idem-api-pg-{tag}"
        now = datetime.now(UTC)
        record = ReplayAuditRecord(
            id=replay_id,
            idempotency_key=idem_key,
            target_type=ReplayTargetType.BATCH,
            target_id=f"ig_bat_{tag}",
            target_stage=ReplayStage.STAGE_1_BRONZE_RAW,
            trace_id=f"trc-api-{tag}",
            parent_trace_id=f"trc-parent-{tag}",
            actor="usr_admin",
            reason="PG adapter verification",
            payload_sha256=hashlib.sha256(f"replay-{tag}".encode()).hexdigest(),
            affected_records=10,
            status=ReplayStatus.INITIATED,
            created_at=now,
        )
        created = await adapter.create_record(record)
        assert created.is_ok
        loaded = await adapter.get_by_idempotency_key(idem_key)
        assert loaded is not None
        assert loaded.id == replay_id

        await adapter.mark_status(
            replay_id,
            status=ReplayStatus.COMPLETED,
            error_message=None,
        )
        updated = await adapter.get_by_idempotency_key(idem_key)
        assert updated is not None
        assert updated.status is ReplayStatus.COMPLETED
