"""Composition unit test verifying all 24 Utility Cell ORM tables share database.Base."""

from __future__ import annotations

import pytest

from audit.models import AuditLogRecord
from connections.models import ConnectionRecord
from database import Base
from delivery_ledger.models import DeliveryLedgerRecord
from energy.entities.tables import BatchManifestRecord
from entity_map.models import GlobalEntityMapRecord
from notification.models import NotificationRouteRecord
from replay.models import ReplayLedgerRecord
from strace.models import TraceEventRecord


@pytest.mark.unit
def test_utility_cell_base_metadata_composes_all_24_tables() -> None:
    assert AuditLogRecord.__tablename__ == "audit_log"
    assert ConnectionRecord.__tablename__ == "connections"
    assert DeliveryLedgerRecord.__tablename__ == "delivery_ledger"
    assert BatchManifestRecord.__tablename__ == "batch_manifests"
    assert GlobalEntityMapRecord.__tablename__ == "global_entity_map"
    assert NotificationRouteRecord.__tablename__ == "notification_routes"
    assert TraceEventRecord.__tablename__ == "trace_events"
    assert ReplayLedgerRecord.__tablename__ == "replay_ledger"
    expected = {
        "meter_assets",
        "batch_manifests",
        "extraction_jobs",
        "extraction_slices",
        "delivery_ledger",
        "meter_events",
        "audit_log",
        "raw_event_audit",
        "global_entity_map",
        "service_orders",
        "work_orders",
        "connections",
        "connection_entities",
        "sync_runs",
        "connection_oauth_tokens",
        "trace_events",
        "replay_ledger",
        "notification_routes",
        "notification_templates",
        "notification_cooldown_buckets",
        "notification_records",
        "notification_deliveries",
        "notification_inbox_states",
        "notification_user_preferences",
    }
    assert expected.issubset(set(Base.metadata.tables.keys()))
    constraint_names = {c.name for c in Base.metadata.tables["batch_manifests"].constraints}
    assert "ck_batch_zero_loss" in constraint_names
