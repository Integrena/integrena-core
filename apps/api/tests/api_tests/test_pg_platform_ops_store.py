"""Narrow PostgreSQL integration tests for SqlAlchemyPlatformOpsStore using SAVEPOINT rollbacks."""

from __future__ import annotations

import contextlib
import hashlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from api.adapters import SqlAlchemyPlatformOpsStore
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
    SqlAlchemyRawEventAuditRepository,
)
from database import DatabaseProvider
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from seedwork import generate_id


class _SavepointDatabaseProvider(DatabaseProvider):
    """DatabaseProvider bound to one outer PG transaction rolled back after each test."""

    def __init__(self, conn: AsyncConnection, *, engine_source: DatabaseProvider) -> None:
        self.engine = engine_source.engine
        self.session_factory = async_sessionmaker(
            bind=conn,
            expire_on_commit=False,
            class_=AsyncSession,
            join_transaction_mode="create_savepoint",
        )

    @contextlib.asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        async with self.session_factory() as session, session.begin_nested():
            yield session


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sqlalchemy_platform_ops_store_reads_writes_workflow_context_pg(
    db_provider: DatabaseProvider,
) -> None:
    async with db_provider.engine.connect() as conn:
        outer_tx = await conn.begin()
        try:
            sp_provider = _SavepointDatabaseProvider(conn, engine_source=db_provider)
            store = SqlAlchemyPlatformOpsStore(db_provider=sp_provider)
            assert await store.ping() is True

            tag = generate_id("ig_plt")[-10:]
            now = datetime.now(UTC)
            corr_id = f"corr-plat-{tag}"
            sha = hashlib.sha256(f"payload-{tag}".encode()).hexdigest()

            in_flight_dlv = DeliveryLedgerEntry.in_flight(
                idempotency_key=f"idem-plat-{tag}",
                target_system="erp_core",
                transport=DeliveryTransport.REST,
                source_ref_type="BATCH",
                source_ref_id=f"bat-{tag}",
                payload_sha256=sha,
                record_count=12,
                correlation_id=corr_id,
                created_at_utc=now - timedelta(minutes=5),
                request_payload_json={"tag": tag},
            ).unwrap()
            dlv = in_flight_dlv.mark_failed(
                error_code="UPSTREAM_503",
                error_detail="ERP maintenance window",
                http_status_code=503,
                failed_at_utc=now,
            ).unwrap()
            raw_event = RawEventAudit.received(
                source_system="erp_core",
                event_type="webhook.push",
                payload_sha256=sha,
                payload_bytes=64,
                request_payload_json={"tag": tag},
                external_dedup_key=f"dedup-{tag}",
                correlation_id=corr_id,
                received_at_utc=now - timedelta(minutes=6),
            ).unwrap()
            async with sp_provider.session() as session:
                dlv_repo = SqlAlchemyDeliveryLedgerRepository(session)
                assert (await dlv_repo.claim_in_flight(in_flight_dlv)).is_ok
                assert (await dlv_repo.update_final(dlv)).is_ok
                assert (await SqlAlchemyRawEventAuditRepository(session).save(raw_event)).is_ok
                await session.commit()

            fetched = await store.get_delivery_by_id(dlv.id)
            assert fetched is not None
            assert fetched.id == dlv.id

            dlv_page = await store.list_deliveries(
                target_system="erp_core",
                status=DeliveryStatus.FAILED,
                correlation_id=corr_id,
            )
            assert dlv_page.total_count == 1
            assert dlv_page.items[0].id == dlv.id

            audit_entry = OperatorAuditEntry.create(
                actor_subject=f"usr_{tag}",
                action=PlatformAuditAction.POLICY_UPDATE.value,
                resource_type="policy",
                resource_id=f"pol_{tag}",
                reason="PG platform ops store audit test",
            )
            appended = await store.append_audit_log(audit_entry)
            assert appended.is_ok

            audit_page = await store.list_audit_log(
                actor_subject=f"usr_{tag}",
                action=PlatformAuditAction.POLICY_UPDATE.value,
                resource_type="policy",
                resource_id=f"pol_{tag}",
            )
            assert audit_page.total_count == 1
            assert audit_page.items[0].id == audit_entry.id

            wf_ctx = await store.get_platform_workflow_context(
                workflow_id=f"stream-events-{corr_id}",
                workflow_type="platform.StreamWorkflow",
            )
            assert wf_ctx.correlation_id == corr_id
            assert wf_ctx.raw_event is not None
            assert wf_ctx.raw_event.id == raw_event.id
            assert any(d.id == dlv.id for d in wf_ctx.deliveries)
        finally:
            await outer_tx.rollback()
