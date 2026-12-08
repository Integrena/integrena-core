"""Pure ltree utility org-unit hierarchy resolution (OpCo -> Region -> Division -> Sub-Division)."""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, datetime

from authz.domain.dtos import MembershipDTO, OrgUnitNodeDTO, RoleAssignmentDTO
from authz.domain.enums import MembershipScope
from canonical import DomainError, Result

_LTREE_LABEL_PATTERN = re.compile(r"^[A-Za-z0-9_]{1,255}$")


def validate_ltree_label(label: str) -> Result[str, DomainError]:
    """Validate a single PostgreSQL ltree path label (alphanumeric + underscore, 1..255 chars)."""
    clean = label.strip()
    if not _LTREE_LABEL_PATTERN.fullmatch(clean):
        return Result.fail(
            DomainError(
                code="INVALID_LTREE_LABEL",
                message=f"Invalid ltree hierarchy label '{label}'.",
                remediation_hint="Use 1..255 ASCII alphanumeric or underscore characters only.",
                retryable=False,
            )
        )
    return Result.ok(clean)


def parse_ancestor_ids(hierarchy_path: str) -> tuple[str, ...]:
    """Parse a dot-delimited ltree path into ordered ancestor IDs from root to leaf."""
    if not hierarchy_path or not hierarchy_path.strip():
        return ()
    return tuple(part.strip() for part in hierarchy_path.strip().split(".") if part.strip())


def detect_hierarchy_cycle(parent_path: str, child_id: str) -> bool:
    """Return True if appending child_id to parent_path would introduce a cycle."""
    clean_child = child_id.strip()
    return clean_child in parse_ancestor_ids(parent_path)


def build_hierarchy_path(parent_path: str | None, node_id: str) -> Result[str, DomainError]:
    """Construct a validated, cycle-free ltree hierarchy path."""
    label_res = validate_ltree_label(node_id)
    if label_res.is_err:
        return Result.fail(label_res.unwrap_err())
    clean_node = label_res.unwrap()
    if parent_path is None or not parent_path.strip():
        return Result.ok(clean_node)

    raw_parts = parent_path.strip().split(".")
    ancestors: list[str] = []
    for raw_part in raw_parts:
        anc_res = validate_ltree_label(raw_part)
        if anc_res.is_err:
            return Result.fail(anc_res.unwrap_err())
        ancestors.append(anc_res.unwrap())
    if clean_node in ancestors:
        return Result.fail(
            DomainError(
                code="HIERARCHY_CYCLE_DETECTED",
                message=f"Adding org unit '{clean_node}' under '{parent_path}' creates a cycle.",
                remediation_hint="Choose a parent org unit that is not a descendant of this node.",
                retryable=False,
            )
        )
    return Result.ok(f"{'.'.join(ancestors)}.{clean_node}")


def resolve_inheritable_ancestors(
    chain_root_to_leaf: Sequence[OrgUnitNodeDTO],
) -> tuple[OrgUnitNodeDTO, ...]:
    """Walk leaf -> root along the org-unit chain, stopping at block_parent_inheritance=True."""
    if not chain_root_to_leaf:
        return ()
    inheritable: list[OrgUnitNodeDTO] = []
    for node in reversed(chain_root_to_leaf):
        inheritable.append(node)
        if node.block_parent_inheritance:
            break
    inheritable.reverse()
    return tuple(inheritable)


def to_aware_utc(ts: datetime) -> datetime:
    """Normalize naive or offset-aware datetimes to timezone-aware UTC."""
    if ts.tzinfo is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def is_membership_active(membership: MembershipDTO, *, now_utc: datetime) -> bool:
    """Return True iff the membership is active and unexpired."""
    if membership.status.strip().lower() != "active":
        return False
    return not (
        membership.expires_at is not None
        and to_aware_utc(membership.expires_at) <= to_aware_utc(now_utc)
    )


def is_role_assignment_active(assignment: RoleAssignmentDTO, *, now_utc: datetime) -> bool:
    """Return True iff the role assignment is unexpired."""
    return not (
        assignment.expires_at is not None
        and to_aware_utc(assignment.expires_at) <= to_aware_utc(now_utc)
    )


def resolve_effective_org_unit_scopes(
    *,
    target_org_unit_id: str,
    inheritable_chain: Sequence[OrgUnitNodeDTO],
    memberships: Sequence[MembershipDTO],
    now_utc: datetime,
) -> frozenset[str]:
    """Resolve org units whose role assignments apply to target_org_unit_id.

    - DIRECT or SUBTREE membership on target_org_unit_id grants access.
    - Only SUBTREE membership on inheritable ancestors grants access down to target_org_unit_id.
    """
    ancestor_ids = {node.org_unit_id for node in inheritable_chain}
    effective: set[str] = set()
    for membership in memberships:
        if not is_membership_active(membership, now_utc=now_utc):
            continue
        if membership.org_unit_id == target_org_unit_id or (
            membership.org_unit_id in ancestor_ids and membership.scope is MembershipScope.SUBTREE
        ):
            effective.add(membership.org_unit_id)
    return frozenset(effective)


def resolve_effective_role_ids(
    *,
    effective_org_units: frozenset[str],
    role_assignments: Sequence[RoleAssignmentDTO],
    now_utc: datetime,
) -> frozenset[str]:
    """Return all active role IDs assigned within any effective org unit."""
    return frozenset(
        assignment.role_id
        for assignment in role_assignments
        if assignment.org_unit_id in effective_org_units
        and is_role_assignment_active(assignment, now_utc=now_utc)
    )
