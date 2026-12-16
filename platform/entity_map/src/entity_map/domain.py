"""Pure domain model for the Global Entity Map (GEM) cross-system identifier registry."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum

from seedwork import (
    DomainError,
    Result,
    ValidationError,
    generate_id,
    is_valid_sha256,
    require_aware_utc,
)


class EntityMapIdPrefix(StrEnum):
    """Canonical entity ID prefix for Global Entity Map rows."""

    GLOBAL_ENTITY_MAP = "ig_gem"


@dataclass(frozen=True)
class GlobalEntityMapEntry:
    """Global Entity Map (GEM) crosswalk entry linking 1 canonical entity to N external system IDs."""

    id: str
    entity_type: str
    canonical_id: str
    external_system: str
    external_id: str
    created_at_utc: datetime
    updated_at_utc: datetime
    last_synced_hash: str | None = None
    last_synced_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        external_id: str,
        now_utc: datetime,
        last_synced_hash: str | None = None,
        last_synced_at_utc: datetime | None = None,
        entry_id: str | None = None,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        clean_type = str(entity_type).strip().upper()
        c_id = canonical_id.strip()
        ext_sys = external_system.strip().lower()
        ext_id = external_id.strip()
        if not clean_type or len(clean_type) > 64 or not c_id or not ext_sys or not ext_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_GEM_MAPPING",
                    message=(
                        "entity_type (<=64 chars), canonical_id, external_system, and external_id "
                        "must be non-empty."
                    ),
                    remediation_hint="Provide valid identifiers for GEM crosswalk registration.",
                )
            )
        ts_err = require_aware_utc(now_utc, "now_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        cleaned_hash: str | None = None
        if last_synced_hash is not None:
            cleaned_hash = last_synced_hash.strip().lower()
            if not is_valid_sha256(cleaned_hash):
                return Result.fail(
                    ValidationError(
                        code="INVALID_SYNC_HASH",
                        message="last_synced_hash must be a 64-character lowercase hex SHA-256 digest.",
                        remediation_hint="Compute SHA-256 over the canonical outbound projection.",
                    )
                )
        if last_synced_at_utc is not None:
            sync_err = require_aware_utc(last_synced_at_utc, "last_synced_at_utc")
            if sync_err is not None:
                return Result.fail(sync_err)
        utc_now = now_utc.astimezone(UTC)
        return Result.ok(
            cls(
                id=(
                    entry_id.strip()
                    if entry_id and entry_id.strip()
                    else generate_id(EntityMapIdPrefix.GLOBAL_ENTITY_MAP)
                ),
                entity_type=clean_type,
                canonical_id=c_id,
                external_system=ext_sys,
                external_id=ext_id,
                created_at_utc=utc_now,
                updated_at_utc=utc_now,
                last_synced_hash=cleaned_hash,
                last_synced_at_utc=(
                    last_synced_at_utc.astimezone(UTC) if last_synced_at_utc is not None else None
                ),
            )
        )

    def with_sync_state(
        self,
        *,
        synced_hash: str,
        synced_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        digest = synced_hash.strip().lower()
        if not is_valid_sha256(digest):
            return Result.fail(
                ValidationError(
                    code="INVALID_SYNC_HASH",
                    message="synced_hash must be a 64-character lowercase hex SHA-256 digest.",
                    remediation_hint="Pass a valid SHA-256 hex digest.",
                )
            )
        ts_err = require_aware_utc(synced_at_utc, "synced_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = synced_at_utc.astimezone(UTC)
        if utc_ts < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="synced_at_utc cannot precede GlobalEntityMapEntry.updated_at_utc.",
                    remediation_hint="Pass a monotonic UTC timestamp when recording sync state.",
                )
            )
        return Result.ok(
            replace(
                self,
                last_synced_hash=digest,
                last_synced_at_utc=utc_ts,
                updated_at_utc=utc_ts,
            )
        )

    def with_reassigned_external_id(
        self,
        *,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        cleaned = new_external_id.strip()
        if not cleaned:
            return Result.fail(
                ValidationError(
                    code="INVALID_GEM_MAPPING",
                    message="new_external_id must be non-empty.",
                    remediation_hint="Provide a non-blank replacement external identifier.",
                )
            )
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_upd = updated_at_utc.astimezone(UTC)
        if utc_upd < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede GlobalEntityMapEntry.updated_at_utc.",
                    remediation_hint="Pass a monotonic UTC timestamp when reassigning GEM.",
                )
            )
        id_changed = cleaned != self.external_id
        return Result.ok(
            replace(
                self,
                external_id=cleaned,
                last_synced_hash=None if id_changed else self.last_synced_hash,
                last_synced_at_utc=None if id_changed else self.last_synced_at_utc,
                updated_at_utc=utc_upd,
            )
        )
