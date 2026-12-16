"""Pure domain unit tests for self-service ConnectionSpec, ConnectionEntityConfig, and SyncRun."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    SyncMode,
    SyncRun,
    SyncRunStatus,
    SyncTriggerType,
)


@pytest.mark.unit
def test_connection_spec_create_rejects_invalid_slug() -> None:
    bad_slug = ConnectionSpec.create(
        slug="Invalid Slug!",
        name="ERP Core",
        category="ERP",
        vendor="partner_erp",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
    )
    assert bad_slug.is_err
    assert bad_slug.unwrap_err().code == "INVALID_CONNECTION_SLUG"

    too_long_category = ConnectionSpec.create(
        slug="erp-prod",
        name="ERP Core",
        category="A" * 33,
        vendor="partner_erp",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
    )
    assert too_long_category.is_err
    assert too_long_category.unwrap_err().code == "INVALID_CONNECTION_CATEGORY"

    blank_fields = ConnectionSpec.create(
        slug="erp-prod",
        name="  ",
        category="ERP",
        vendor="partner_erp",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
    )
    assert blank_fields.is_err
    assert blank_fields.unwrap_err().code == "INVALID_CONNECTION"


@pytest.mark.unit
def test_connection_spec_create_validates_secret_ref() -> None:
    bad_secret = ConnectionSpec.create(
        slug="erp-prod",
        name="ERP Core",
        category="ERP",
        vendor="partner_erp",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
        secret_ref="raw secret with spaces",
    )
    assert bad_secret.is_err
    assert bad_secret.unwrap_err().code == "INVALID_SECRET_REF"

    created = ConnectionSpec.create(
        slug="erp-prod",
        name="ERP Core",
        category="ERP",
        vendor="partner_erp",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/enterprise",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="partner_erp_oauth",
    ).unwrap()
    assert created.id.startswith("ig_con_")
    assert created.status is ConnectionStatus.ACTIVE
    assert created.secret_ref == "partner_erp_oauth"


@pytest.mark.unit
def test_connection_entity_requires_interval_for_scheduled_mode() -> None:
    missing_conn = ConnectionEntityConfig.create(
        connection_id=" ",
        source_entity_name="Accounts",
        canonical_entity_type="ACCOUNT",
    )
    assert missing_conn.is_err
    assert missing_conn.unwrap_err().code == "INVALID_CONNECTION_ENTITY"

    missing_interval = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="Accounts",
        canonical_entity_type="ACCOUNT",
        sync_mode=SyncMode.SCHEDULED,
    )
    assert missing_interval.is_err
    assert missing_interval.unwrap_err().code == "MISSING_SCHEDULE_INTERVAL"

    scheduled = ConnectionEntityConfig.create(
        connection_id="ig_con_1",
        source_entity_name="Accounts",
        canonical_entity_type="ACCOUNT",
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
    ).unwrap()
    assert scheduled.id.startswith("ig_ent_")
    assert scheduled.schedule_interval == "15m"


@pytest.mark.unit
def test_sync_run_lifecycle_transitions() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    run = SyncRun.queued(
        connection_entity_id="ig_ent_1",
        trigger_type=SyncTriggerType.MANUAL,
        correlation_id="corr-sync-1",
        now_utc=now,
    )
    assert run.id.startswith("ig_run_")
    assert run.status is SyncRunStatus.QUEUED
    assert run.completed_at_utc is None

    running = run.mark_running(temporal_workflow_id="sync:ig_con_1:ig_ent_1")
    assert running.status is SyncRunStatus.RUNNING
    assert running.temporal_workflow_id == "sync:ig_con_1:ig_ent_1"

    completed = running.mark_completed(
        records_fetched=10,
        records_synced=9,
        records_failed=1,
        completed_at_utc=now,
    )
    assert completed.status is SyncRunStatus.COMPLETED
    assert completed.records_synced == 9
    assert completed.completed_at_utc == now

    failed = running.mark_failed(error_detail="Upstream HTTP 503", completed_at_utc=now)
    assert failed.status is SyncRunStatus.FAILED
    assert failed.error_detail == "Upstream HTTP 503"
