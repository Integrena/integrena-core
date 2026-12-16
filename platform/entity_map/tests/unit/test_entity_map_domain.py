"""Pure unit tests for platform/entity_map domain invariants and explicit reassignment."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from entity_map import (
    GlobalEntityMapEntry,
    apply_gem_reassignment,
    gem_entry_to_domain,
    gem_entry_to_record,
    validate_gem_upsert,
)

_NOW = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
_SHA = "c" * 64


@pytest.mark.unit
def test_gem_entry_create_rejects_overlong_entity_type() -> None:
    too_long = GlobalEntityMapEntry.create(
        entity_type="E" * 65,
        canonical_id="can-1",
        external_system="erp",
        external_id="EXT-1",
        now_utc=_NOW,
    )
    assert too_long.is_err
    assert too_long.unwrap_err().code == "INVALID_GEM_MAPPING"


@pytest.mark.unit
def test_gem_entry_create_allocates_prefixed_id_when_blank_id_supplied() -> None:
    entry = GlobalEntityMapEntry.create(
        entity_type="account",
        canonical_id="can-1",
        external_system="ERP",
        external_id="EXT-1",
        now_utc=_NOW,
        last_synced_hash=_SHA,
        last_synced_at_utc=_NOW,
        entry_id="   ",
    ).unwrap()
    assert entry.id.startswith("ig_gem_")
    assert entry.entity_type == "ACCOUNT"
    assert entry.external_system == "erp"


@pytest.mark.unit
def test_gem_entry_blocks_silent_external_id_overwrite() -> None:
    initial = GlobalEntityMapEntry.create(
        entity_type="ACCOUNT",
        canonical_id="can-1",
        external_system="erp",
        external_id="EXT-1",
        now_utc=_NOW,
    ).unwrap()
    conflicting = GlobalEntityMapEntry.create(
        entity_type="ACCOUNT",
        canonical_id="can-1",
        external_system="erp",
        external_id="EXT-2",
        now_utc=_NOW + timedelta(minutes=1),
    ).unwrap()
    record = gem_entry_to_record(initial)
    err = validate_gem_upsert(record, conflicting)
    assert err is not None
    assert err.code == "GEM_EXTERNAL_ID_IMMUTABLE"


@pytest.mark.unit
def test_gem_entry_supports_explicit_external_id_reassignment() -> None:
    initial = GlobalEntityMapEntry.create(
        entity_type="ACCOUNT",
        canonical_id="can-1",
        external_system="erp",
        external_id="EXT-1",
        now_utc=_NOW,
    ).unwrap()
    record = gem_entry_to_record(initial)
    reassigned = initial.with_reassigned_external_id(
        new_external_id="EXT-2",
        updated_at_utc=_NOW + timedelta(minutes=2),
    ).unwrap()
    apply_gem_reassignment(record, reassigned)
    assert gem_entry_to_domain(record).external_id == "EXT-2"
