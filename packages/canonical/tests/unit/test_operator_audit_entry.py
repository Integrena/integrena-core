"""Pure unit tests for OperatorAuditEntry invariants."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from canonical import OperatorAuditEntry


@pytest.mark.unit
def test_operator_audit_entry_validates_all_required_fields() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    valid = OperatorAuditEntry.create(
        actor_subject="usr_admin",
        action="REPLAY",
        resource_type="batch",
        resource_id="ig_bat_1",
        reason="INC-100",
        metadata={"k": "v"},
        created_at_utc=now,
    )
    assert valid.id.startswith("ig_aud_")
    assert valid.metadata == {"k": "v"}

    bad_cases = (
        (" ", "a", "b", "c", "d", "e"),
        ("ig_aud_1", " ", "b", "c", "d", "e"),
        ("ig_aud_1", "a", " ", "c", "d", "e"),
        ("ig_aud_1", "a", "b", " ", "d", "e"),
        ("ig_aud_1", "a", "b", "c", " ", "e"),
        ("ig_aud_1", "a", "b", "c", "d", " "),
    )
    for eid, actor, action, rtype, rid, reason in bad_cases:
        with pytest.raises(ValueError):
            OperatorAuditEntry(
                id=eid,
                actor_subject=actor,
                action=action,
                resource_type=rtype,
                resource_id=rid,
                reason=reason,
                created_at_utc=now,
            )
