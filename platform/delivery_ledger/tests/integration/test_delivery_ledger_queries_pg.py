"""Narrow PostgreSQL integration tests for platform/delivery_ledger CQRS query port."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider
from delivery_ledger import (
    DatabaseProviderDeliveryLedgerRepository,
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from seedwork import JsonValue


@pytest.mark.narrow_integration
async def test_delivery_ledger_query_filters_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyDeliveryLedgerRepository(db_session)
    now = datetime(2026, 6, 4, 12, 0, tzinfo=UTC)
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-dlv-query-pg-1",
        target_system="enterprise_erp",
        transport=DeliveryTransport.REST,
        source_ref_type="BATCH",
        source_ref_id="src-batch-pg-1",
        correlation_id="corr-dlv-query-pg-1",
        payload_sha256=hashlib.sha256(b"dlv-query-pg-1").hexdigest(),
        request_payload_json={"batch": "src-batch-pg-1"},
        record_count=3,
        created_at_utc=now,
    ).unwrap()
    claimed = (await repo.claim_in_flight(entry, now_utc=now)).unwrap().entry
    failed = claimed.mark_failed(
        error_code="HTTP_503",
        error_detail="Upstream unavailable",
        http_status_code=503,
        failed_at_utc=now + timedelta(seconds=2),
    ).unwrap()
    assert (await repo.update_final(failed)).is_ok

    listed = await repo.list_deliveries(
        target_system="enterprise_erp",
        status=DeliveryStatus.FAILED,
        correlation_id="corr-dlv-query-pg-1",
        from_utc=now - timedelta(minutes=5),
        to_utc=now + timedelta(minutes=5),
    )
    assert [d.id for d in listed] == [claimed.id]
    assert (
        await repo.count_deliveries(
            target_system="enterprise_erp",
            status=DeliveryStatus.FAILED,
            correlation_id="corr-dlv-query-pg-1",
            from_utc=now - timedelta(minutes=5),
            to_utc=now + timedelta(minutes=5),
        )
        == 1
    )
    assert await repo.get_by_id("   ") is None
    assert [d.id for d in await repo.get_by_ids([claimed.id, claimed.id])] == [claimed.id]
    assert await repo.get_by_ids([]) == ()
    assert [d.id for d in await repo.find_matching_queries(("corr-dlv-query-pg-1",))] == [
        claimed.id
    ]
    assert await repo.find_matching_queries(("  ",)) == ()


@pytest.mark.narrow_integration
async def test_delivery_ledger_list_tie_breaks_by_id_desc_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyDeliveryLedgerRepository(db_session)
    same_ts = datetime(2026, 6, 4, 12, 30, tzinfo=UTC)
    first = replace(
        DeliveryLedgerEntry.in_flight(
            idempotency_key="idem-dlv-tie-1",
            target_system="tie_erp",
            transport=DeliveryTransport.REST,
            source_ref_type="BATCH",
            source_ref_id="src-tie-1",
            correlation_id="corr-dlv-tie-1",
            payload_sha256="c" * 64,
            request_payload_json={"seq": 1},
            record_count=1,
            created_at_utc=same_ts,
        ).unwrap(),
        id="ig_dlv_tie_0001",
    )
    second = replace(
        DeliveryLedgerEntry.in_flight(
            idempotency_key="idem-dlv-tie-2",
            target_system="tie_erp",
            transport=DeliveryTransport.REST,
            source_ref_type="BATCH",
            source_ref_id="src-tie-2",
            correlation_id="corr-dlv-tie-1",
            payload_sha256="d" * 64,
            request_payload_json={"seq": 2},
            record_count=1,
            created_at_utc=same_ts,
        ).unwrap(),
        id="ig_dlv_tie_0002",
    )
    assert (await repo.claim_in_flight(first, now_utc=same_ts)).is_ok
    assert (await repo.claim_in_flight(second, now_utc=same_ts)).is_ok

    listed = await repo.list_deliveries(correlation_id="corr-dlv-tie-1")
    assert [d.id for d in listed] == ["ig_dlv_tie_0002", "ig_dlv_tie_0001"]


@pytest.mark.narrow_integration
async def test_delivery_ledger_payload_contains_uses_partial_gin_index_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyDeliveryLedgerRepository(db_session)
    now = datetime(2026, 6, 4, 13, 0, tzinfo=UTC)
    match_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-dlv-gin-match-1",
        target_system="downstream_sys",
        transport=DeliveryTransport.REST,
        source_ref_type="CLUSTER_BATCH",
        source_ref_id="cluster-1",
        correlation_id="corr-dlv-gin-1",
        payload_sha256="a" * 64,
        request_payload_json={
            "items": [
                {"itemId": "rec_target_1", "externalId": "ext_target_1"},
                {"itemId": "rec_peer_2", "externalId": "ext_peer_2"},
            ]
        },
        record_count=2,
        created_at_utc=now,
    ).unwrap()
    other_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-dlv-gin-other-1",
        target_system="downstream_sys",
        transport=DeliveryTransport.REST,
        source_ref_type="CLUSTER_BATCH",
        source_ref_id="cluster-2",
        correlation_id="corr-dlv-gin-2",
        payload_sha256="b" * 64,
        request_payload_json={"other": True},
        record_count=1,
        created_at_utc=now,
    ).unwrap()
    claimed_match = (await repo.claim_in_flight(match_entry, now_utc=now)).unwrap().entry
    assert (await repo.claim_in_flight(other_entry, now_utc=now)).is_ok

    by_id = await repo.find_by_source_ref_type_and_payload_contains(
        source_ref_type="CLUSTER_BATCH",
        payload_patterns=({"items": [{"itemId": "rec_target_1"}]},),
    )
    assert [d.id for d in by_id] == [claimed_match.id]

    by_ext = await repo.find_by_source_ref_type_and_payload_contains(
        source_ref_type="CLUSTER_BATCH",
        payload_patterns=({"items": [{"externalId": "ext_target_1"}]},),
    )
    assert [d.id for d in by_ext] == [claimed_match.id]

    no_match = await repo.find_by_source_ref_type_and_payload_contains(
        source_ref_type="CLUSTER_BATCH",
        payload_patterns=({"items": [{"itemId": "rec_nonexistent"}]},),
    )
    assert no_match == ()

    # Force index planner preference inside this rolled-back transaction to verify partial GIN eligibility.
    await db_session.execute(text("SET LOCAL enable_seqscan = off"))
    plan_rows = (
        (
            await db_session.execute(
                text(
                    "EXPLAIN SELECT id FROM delivery_ledger "
                    "WHERE request_payload_json IS NOT NULL "
                    'AND request_payload_json @> \'{"items":[{"itemId":"rec_target_1"}]}\'::jsonb'
                )
            )
        )
        .scalars()
        .all()
    )
    plan_text = "\n".join(str(line) for line in plan_rows)
    assert "ix_delivery_ledger_request_payload_gin" in plan_text


@pytest.mark.narrow_integration
async def test_delivery_ledger_query_guards_reject_unbounded_inputs_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyDeliveryLedgerRepository(db_session)

    with pytest.raises(ValueError, match="at most 200"):
        await repo.find_matching_queries([f"q-{i}" for i in range(201)])

    with pytest.raises(ValueError, match="empty mapping"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=({},),
        )

    with pytest.raises(ValueError, match="empty list"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=({"items": []},),
        )

    with pytest.raises(ValueError, match="empty mapping"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=({"items": [{}]},),
        )

    with pytest.raises(ValueError, match="concrete JSON scalars"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=({"items": None},),
        )

    with pytest.raises(ValueError, match="non-finite floats"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=({"metric": float("nan")},),
        )

    with pytest.raises(ValueError, match="NUL bytes"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=({"text": "bad\x00value"},),
        )

    deep: dict[str, JsonValue] = {"leaf": "ok"}
    for _ in range(10):
        deep = {"nested": deep}
    with pytest.raises(ValueError, match="nesting depth"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=(deep,),
        )

    with pytest.raises(ValueError, match="at most 16"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=tuple({"k": i} for i in range(17)),
        )

    with pytest.raises(ValueError, match="4096 bytes"):
        await repo.find_by_source_ref_type_and_payload_contains(
            source_ref_type="CLUSTER_BATCH",
            payload_patterns=({"blob": "x" * 5000},),
        )


@pytest.mark.narrow_integration
async def test_database_provider_delivery_ledger_query_wrappers_pg(
    savepoint_db_provider: DatabaseProvider,
) -> None:
    repo = DatabaseProviderDeliveryLedgerRepository(savepoint_db_provider)
    now = datetime(2026, 6, 4, 14, 0, tzinfo=UTC)
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-dp-dlv-query-1",
        target_system="dp_target",
        transport=DeliveryTransport.REST,
        source_ref_type="DP_CLUSTER",
        source_ref_id="dp-src-1",
        correlation_id="corr-dp-dlv-1",
        payload_sha256="e" * 64,
        request_payload_json={"key": "dp-val-1"},
        record_count=1,
        created_at_utc=now,
    ).unwrap()
    claimed = (await repo.claim_in_flight(entry, now_utc=now)).unwrap().entry
    assert [d.id for d in await repo.get_by_ids([claimed.id])] == [claimed.id]
    assert len(await repo.list_deliveries(correlation_id="corr-dp-dlv-1")) == 1
    assert await repo.count_deliveries(correlation_id="corr-dp-dlv-1") == 1
    assert [d.id for d in await repo.find_matching_queries(("corr-dp-dlv-1",))] == [claimed.id]
    gin_found = await repo.find_by_source_ref_type_and_payload_contains(
        source_ref_type="DP_CLUSTER",
        payload_patterns=({"key": "dp-val-1"},),
    )
    assert [d.id for d in gin_found] == [claimed.id]
