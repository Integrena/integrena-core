"""Shared GEM parent-dependency crosswalk DTOs and Temporal Signal contract."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ParentLinkCheckRequestDto:
    """Activity input verifying whether a parent entity already exists in GEM."""

    parent_entity_type: str
    parent_canonical_id: str
    target_system: str


@dataclass(frozen=True)
class ParentLinkCheckResultDto:
    """Activity output indicating whether parent GEM crosswalk is linked."""

    is_linked: bool
    external_parent_id: str | None = None


@dataclass(frozen=True)
class ParentLinkedSignal:
    """Signal waking a waiting child sync workflow once its parent entity links in GEM."""

    parent_entity_type: str
    parent_canonical_id: str
    external_parent_id: str
    target_system: str


@dataclass(frozen=True)
class ErpSyncOutcomeDto:
    """Typed terminal outcome returned by explicit ERP entity sync workflows."""

    canonical_id: str
    target_system: str
    external_entity_id: str | None
    delivery_ledger_id: str | None
    skipped_unchanged: bool
    parent_wait_timed_out: bool = False
