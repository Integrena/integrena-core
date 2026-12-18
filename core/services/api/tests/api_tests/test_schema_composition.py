"""Composition-root unit test verifying all 20 Layer-1 platform ORM tables share database.Base."""

from __future__ import annotations

import pytest

from audit import AuditLogRecord, RawEventAuditRecord
from connections import (
    ConnectionEntityRecord,
    ConnectionOAuthTokenRecord,
    ConnectionRecord,
    SyncRunRecord,
)
from database import Base
from delivery_ledger import DeliveryLedgerRecord
from entity_map import GlobalEntityMapRecord
from notification.models import (
    NotificationCooldownBucketRecord,
    NotificationDeliveryRecord,
    NotificationInboxStateRecord,
    NotificationRecordOrm,
    NotificationRouteRecord,
    NotificationTemplateRecord,
    NotificationUserPreferenceRecord,
)
from policies import PolicyRecord
from replay.models import ReplayLedgerRecord
from strace.models import TraceEventRecord
from webhooks import WebhookEndpointRecord, WebhookEventRouteRecord


@pytest.mark.unit
def test_platform_base_metadata_composes_all_20_layer1_tables() -> None:
    registered_tablenames = {
        DeliveryLedgerRecord.__tablename__,
        AuditLogRecord.__tablename__,
        RawEventAuditRecord.__tablename__,
        GlobalEntityMapRecord.__tablename__,
        ConnectionRecord.__tablename__,
        ConnectionEntityRecord.__tablename__,
        SyncRunRecord.__tablename__,
        ConnectionOAuthTokenRecord.__tablename__,
        TraceEventRecord.__tablename__,
        ReplayLedgerRecord.__tablename__,
        WebhookEndpointRecord.__tablename__,
        WebhookEventRouteRecord.__tablename__,
        PolicyRecord.__tablename__,
        NotificationRouteRecord.__tablename__,
        NotificationTemplateRecord.__tablename__,
        NotificationCooldownBucketRecord.__tablename__,
        NotificationRecordOrm.__tablename__,
        NotificationDeliveryRecord.__tablename__,
        NotificationInboxStateRecord.__tablename__,
        NotificationUserPreferenceRecord.__tablename__,
    }
    expected = {
        "delivery_ledger",
        "audit_log",
        "raw_event_audit",
        "global_entity_map",
        "connections",
        "connection_entities",
        "sync_runs",
        "connection_oauth_tokens",
        "trace_events",
        "replay_ledger",
        "webhook_endpoints",
        "webhook_event_routes",
        "policies",
        "notification_routes",
        "notification_templates",
        "notification_cooldown_buckets",
        "notification_records",
        "notification_deliveries",
        "notification_inbox_states",
        "notification_user_preferences",
    }
    assert registered_tablenames == expected
    assert expected.issubset(set(Base.metadata.tables.keys()))
