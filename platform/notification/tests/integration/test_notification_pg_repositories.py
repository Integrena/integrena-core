"""Narrow PostgreSQL SAVEPOINT integration tests for platform/notification repositories."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider
from notification import (
    AlertCategory,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationRecord,
    NotificationRoute,
    NotificationSeverity,
)
from notification.adapters import (
    SqlAlchemyNotificationCooldownRepository,
    SqlAlchemyNotificationDeliveryRepository,
    SqlAlchemyNotificationRecordRepository,
    SqlAlchemyNotificationRouteRepository,
)


def _pg_url() -> str | None:
    return os.environ.get("INTEGRENA_TEST_DATABASE_URL") or os.environ.get("INTEGRENA_DATABASE_URL")


@pytest.fixture
async def pg_session() -> AsyncIterator[AsyncSession]:
    url = _pg_url()
    if not url:
        pytest.skip("INTEGRENA_DATABASE_URL not configured for narrow PG integration tests.")
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as conn:
            tx = await conn.begin()
            nested = await conn.begin_nested()
            session = AsyncSession(bind=conn, expire_on_commit=False)
            try:
                yield session
            finally:
                await session.close()
                if nested.is_active:
                    await nested.rollback()
                await tx.rollback()
    finally:
        await provider.close()


@pytest.mark.narrow_integration
async def test_pg_cooldown_bucket_coalesces_duplicate_claims(
    pg_session: AsyncSession,
) -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    routes = SqlAlchemyNotificationRouteRepository(pg_session)
    cooldowns = SqlAlchemyNotificationCooldownRepository(pg_session)

    await routes.upsert(
        NotificationRoute(
            id="nrt_pg_test_1",
            name="PG Cooldown Route",
            event_type="energy.outage.escalated",
            channel=NotificationChannel.IN_APP,
            min_severity=NotificationSeverity.HIGH,
            target_audiences=("role_ops_operator",),
            cooldown_seconds=300,
        )
    )
    first = await cooldowns.claim_or_suppress(
        route_id="nrt_pg_test_1",
        dedup_key="feeder:FDR-PG-1",
        bucket_epoch=12345,
        candidate_notification_id="ntf_pg_1",
        occurred_at=now,
    )
    assert first.is_fresh is True
    assert first.first_notification_id == "ntf_pg_1"
    assert first.suppressed_count == 0

    second = await cooldowns.claim_or_suppress(
        route_id="nrt_pg_test_1",
        dedup_key="feeder:FDR-PG-1",
        bucket_epoch=12345,
        candidate_notification_id="ntf_pg_2",
        occurred_at=now + timedelta(seconds=10),
    )
    assert second.is_fresh is False
    assert second.first_notification_id == "ntf_pg_1"
    assert second.suppressed_count == 1


@pytest.mark.narrow_integration
async def test_pg_route_upsert_after_get_returns_updated_fields(
    pg_session: AsyncSession,
) -> None:
    routes = SqlAlchemyNotificationRouteRepository(pg_session)
    initial = NotificationRoute(
        id="nrt_pg_upsert_1",
        name="Original Name",
        event_type="energy.outage.escalated",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        cooldown_seconds=60,
        enabled=True,
    )
    await routes.upsert(initial)
    loaded = await routes.get_by_id("nrt_pg_upsert_1")
    assert loaded is not None
    assert loaded.name == "Original Name"

    updated = await routes.upsert(
        NotificationRoute(
            id="nrt_pg_upsert_1",
            name="Updated Name",
            event_type="energy.outage.escalated",
            channel=NotificationChannel.IN_APP,
            min_severity=NotificationSeverity.CRITICAL,
            target_audiences=("role_ops_operator",),
            cooldown_seconds=300,
            enabled=False,
        )
    )
    assert updated.name == "Updated Name"
    assert updated.min_severity is NotificationSeverity.CRITICAL
    assert updated.enabled is False


@pytest.mark.narrow_integration
async def test_pg_record_insert_if_absent_deduplicates_idempotency_key(
    pg_session: AsyncSession,
) -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    records = SqlAlchemyNotificationRecordRepository(pg_session)
    first_rec = NotificationRecord(
        id="ntf_pg_idem_1",
        event_type="energy.idem",
        category=AlertCategory.SYSTEM,
        severity=NotificationSeverity.INFO,
        title="First",
        body="Body",
        dedup_key="d1",
        idempotency_key="idem-unique-pg-1",
        source_service="test",
        correlation_id=None,
        deep_link_path=None,
        payload={},
        target_audiences=("*",),
        recipient_subject=None,
        suppressed_count=0,
        created_at=now,
    )
    created_first, persisted_first = await records.insert_if_absent(first_rec)
    assert created_first is True
    assert persisted_first.id == "ntf_pg_idem_1"

    duplicate_rec = NotificationRecord(
        id="ntf_pg_idem_2",
        event_type="energy.idem",
        category=AlertCategory.SYSTEM,
        severity=NotificationSeverity.INFO,
        title="Second",
        body="Body",
        dedup_key="d1",
        idempotency_key="idem-unique-pg-1",
        source_service="test",
        correlation_id=None,
        deep_link_path=None,
        payload={},
        target_audiences=("*",),
        recipient_subject=None,
        suppressed_count=0,
        created_at=now,
    )
    created_second, persisted_second = await records.insert_if_absent(duplicate_rec)
    assert created_second is False
    assert persisted_second.id == "ntf_pg_idem_1"


@pytest.mark.narrow_integration
async def test_pg_inbox_enforces_audience_isolation(
    pg_session: AsyncSession,
) -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    routes = SqlAlchemyNotificationRouteRepository(pg_session)
    records = SqlAlchemyNotificationRecordRepository(pg_session)
    deliveries = SqlAlchemyNotificationDeliveryRepository(pg_session)

    await routes.upsert(
        NotificationRoute(
            id="nrt_pg_sec",
            name="Security Auditors Only",
            event_type="security.alert",
            channel=NotificationChannel.IN_APP,
            min_severity=NotificationSeverity.HIGH,
            target_audiences=("role_security_auditor",),
        )
    )
    await records.insert(
        NotificationRecord(
            id="ntf_pg_sec_1",
            event_type="security.alert",
            category=AlertCategory.SECURITY,
            severity=NotificationSeverity.HIGH,
            title="Restricted Audit Event",
            body="Only visible to security auditors",
            dedup_key="sec:1",
            idempotency_key="idem-pg-sec-1",
            source_service="authz",
            correlation_id=None,
            deep_link_path="/audit-log",
            payload={},
            target_audiences=("role_security_auditor",),
            recipient_subject=None,
            suppressed_count=0,
            created_at=now,
        )
    )
    await deliveries.insert(
        NotificationDelivery(
            id="ndl_pg_sec_1",
            notification_id="ntf_pg_sec_1",
            route_id="nrt_pg_sec",
            route_name="Security Auditors Only",
            channel=NotificationChannel.IN_APP,
            status=DeliveryStatus.DELIVERED,
            attempt_count=1,
            http_status=None,
            error_code=None,
            error_message=None,
            external_message_id=None,
            last_attempt_at=now,
            delivered_at=now,
            created_at=now,
        )
    )

    marked_unauth = await records.mark_read(
        notification_id="ntf_pg_sec_1",
        user_subject="viewer@utility.local",
        user_audiences=("role_ops_viewer",),
        read_at=now,
    )
    assert marked_unauth is False

    marked_auth = await records.mark_read(
        notification_id="ntf_pg_sec_1",
        user_subject="auditor@utility.local",
        user_audiences=("role_security_auditor",),
        read_at=now,
    )
    assert marked_auth is True

    acked = await records.acknowledge(
        notification_id="ntf_pg_sec_1",
        user_subject="auditor@utility.local",
        user_audiences=("role_security_auditor",),
        acknowledged_at=now,
    )
    assert acked is True

    marked_all = await records.mark_all_read(
        user_subject="auditor2@utility.local",
        user_audiences=("role_security_auditor",),
        read_at=now,
    )
    assert marked_all >= 1


@pytest.mark.narrow_integration
async def test_pg_route_delete_preserves_delivery_audit_with_null_route_id(
    pg_session: AsyncSession,
) -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    routes = SqlAlchemyNotificationRouteRepository(pg_session)
    records = SqlAlchemyNotificationRecordRepository(pg_session)
    deliveries = SqlAlchemyNotificationDeliveryRepository(pg_session)

    await routes.upsert(
        NotificationRoute(
            id="nrt_pg_del",
            name="Deletable Route",
            event_type="system.del",
            channel=NotificationChannel.IN_APP,
            min_severity=NotificationSeverity.INFO,
            target_audiences=("*",),
        )
    )
    await records.insert(
        NotificationRecord(
            id="ntf_pg_del_1",
            event_type="system.del",
            category=AlertCategory.SYSTEM,
            severity=NotificationSeverity.INFO,
            title="Del Test",
            body="Body",
            dedup_key="del:1",
            idempotency_key="idem-pg-del-1",
            source_service="test",
            correlation_id=None,
            deep_link_path=None,
            payload={},
            target_audiences=("*",),
            recipient_subject=None,
            suppressed_count=0,
            created_at=now,
        )
    )
    await deliveries.insert(
        NotificationDelivery(
            id="ndl_pg_del_1",
            notification_id="ntf_pg_del_1",
            route_id="nrt_pg_del",
            route_name="Deletable Route",
            channel=NotificationChannel.IN_APP,
            status=DeliveryStatus.DELIVERED,
            attempt_count=1,
            http_status=None,
            error_code=None,
            error_message=None,
            external_message_id=None,
            last_attempt_at=now,
            delivered_at=now,
            created_at=now,
        )
    )

    deleted = await routes.delete("nrt_pg_del")
    assert deleted is True
    preserved = await deliveries.get_by_id("ndl_pg_del_1")
    assert preserved is not None
    assert preserved.route_id is None
    assert preserved.route_name == "Deletable Route"

    purged = await records.delete_expired_batch(cutoff=now + timedelta(minutes=1), limit=10)
    assert purged >= 1
