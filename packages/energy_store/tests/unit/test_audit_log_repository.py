"""Unit tests for OperatorAuditEntry mapper and AuditLogRepository / OpsReadRepository validation."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from canonical import OperatorAuditEntry
from energy_store.repositories.audit_log_repository import (
    audit_log_to_domain,
    audit_log_to_record,
)


@pytest.mark.unit
def test_operator_audit_entry_mapper_roundtrips_all_fields() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    entry = OperatorAuditEntry.create(
        actor_subject="usr_admin",
        action="DELIVERY_REPLAY",
        resource_type="delivery_ledger",
        resource_id="ig_dlv_1",
        reason="INC-42 MDM recovered",
        metadata={"target_system": "oracle_mdm"},
        created_at_utc=now,
    )
    orm_rec = audit_log_to_record(entry)
    assert audit_log_to_domain(orm_rec) == entry


@pytest.mark.unit
def test_operator_audit_entry_rejects_blank_reason_or_naive_timestamp() -> None:
    with pytest.raises(ValueError, match="reason"):
        OperatorAuditEntry.create(
            actor_subject="usr_1",
            action="REPLAY",
            resource_type="batch",
            resource_id="ig_bat_1",
            reason="   ",
        )
    with pytest.raises(ValueError, match="timezone-aware"):
        OperatorAuditEntry.create(
            actor_subject="usr_1",
            action="REPLAY",
            resource_type="batch",
            resource_id="ig_bat_1",
            reason="INC-1",
            created_at_utc=datetime(2026, 6, 1, 12, 0),
        )
