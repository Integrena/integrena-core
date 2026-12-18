"""Unit tests for pure ltree utility org-unit hierarchy resolution."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from authz.domain import (
    MembershipDTO,
    MembershipScope,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    RoleAssignmentDTO,
    build_hierarchy_path,
    detect_hierarchy_cycle,
    parse_ancestor_ids,
    resolve_effective_org_unit_scopes,
    resolve_effective_role_ids,
    resolve_inheritable_ancestors,
    validate_ltree_label,
)


@pytest.mark.unit
def test_validate_ltree_label_accepts_alphanumeric_underscore() -> None:
    assert validate_ltree_label("opco_north_01").unwrap() == "opco_north_01"
    bad = validate_ltree_label("north-region!")
    assert bad.is_err
    assert bad.unwrap_err().code == "INVALID_LTREE_LABEL"


@pytest.mark.unit
def test_build_hierarchy_path_detects_cycles() -> None:
    root = build_hierarchy_path(None, "opco_1").unwrap()
    reg = build_hierarchy_path(root, "reg_west").unwrap()
    div = build_hierarchy_path(reg, "div_bay").unwrap()
    assert div == "opco_1.reg_west.div_bay"
    assert parse_ancestor_ids(div) == ("opco_1", "reg_west", "div_bay")
    assert detect_hierarchy_cycle(div, "reg_west") is True

    cycle = build_hierarchy_path(div, "opco_1")
    assert cycle.is_err
    assert cycle.unwrap_err().code == "HIERARCHY_CYCLE_DETECTED"

    double_dot = build_hierarchy_path("opco_1..reg_west", "div_bay")
    assert double_dot.is_err
    assert double_dot.unwrap_err().code == "INVALID_LTREE_LABEL"


@pytest.mark.unit
def test_resolve_inheritable_ancestors_halts_at_blocked_division() -> None:
    opco = OrgUnitNodeDTO("opco_1", "Acme Power", OrgUnitLevel.OPERATING_COMPANY, "opco_1")
    reg = OrgUnitNodeDTO("reg_west", "West Region", OrgUnitLevel.REGION, "opco_1.reg_west")
    div = OrgUnitNodeDTO(
        "div_ring",
        "Ring-Fenced Division",
        OrgUnitLevel.DIVISION,
        "opco_1.reg_west.div_ring",
        block_parent_inheritance=True,
    )
    sub = OrgUnitNodeDTO(
        "sub_1",
        "Sub-Division 1",
        OrgUnitLevel.SUB_DIVISION,
        "opco_1.reg_west.div_ring.sub_1",
    )
    inheritable = resolve_inheritable_ancestors((opco, reg, div, sub))
    assert [n.org_unit_id for n in inheritable] == ["div_ring", "sub_1"]


@pytest.mark.unit
def test_resolve_effective_scopes_requires_subtree_for_ancestors() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco = OrgUnitNodeDTO("opco_1", "Acme Power", OrgUnitLevel.OPERATING_COMPANY, "opco_1")
    reg = OrgUnitNodeDTO("reg_west", "West Region", OrgUnitLevel.REGION, "opco_1.reg_west")
    div = OrgUnitNodeDTO(
        "div_bay", "Bay Division", OrgUnitLevel.DIVISION, "opco_1.reg_west.div_bay"
    )
    memberships = (
        MembershipDTO("opco_1", scope=MembershipScope.DIRECT),
        MembershipDTO("reg_west", scope=MembershipScope.SUBTREE),
        MembershipDTO("div_bay", scope=MembershipScope.DIRECT, expires_at=now - timedelta(hours=1)),
    )
    scopes = resolve_effective_org_unit_scopes(
        target_org_unit_id="div_bay",
        inheritable_chain=(opco, reg, div),
        memberships=memberships,
        now_utc=now,
    )
    assert scopes == frozenset({"reg_west"})

    roles = resolve_effective_role_ids(
        effective_org_units=scopes,
        role_assignments=(
            RoleAssignmentDTO("reg_west", "role_ops_viewer"),
            RoleAssignmentDTO("opco_1", "role_ops_replay_admin"),
            RoleAssignmentDTO("reg_west", "role_expired", expires_at=now - timedelta(seconds=1)),
        ),
        now_utc=now,
    )
    assert roles == frozenset({"role_ops_viewer"})


@pytest.mark.unit
def test_resolve_effective_scopes_normalizes_naive_expiry_timestamps() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco = OrgUnitNodeDTO("opco_1", "Acme Power", OrgUnitLevel.OPERATING_COMPANY, "opco_1")
    naive_future = datetime(2026, 6, 1, 13, 0)
    naive_past = datetime(2026, 6, 1, 11, 0)
    scopes = resolve_effective_org_unit_scopes(
        target_org_unit_id="opco_1",
        inheritable_chain=(opco,),
        memberships=(
            MembershipDTO("opco_1", scope=MembershipScope.DIRECT, expires_at=naive_future),
        ),
        now_utc=now,
    )
    assert scopes == frozenset({"opco_1"})
    roles = resolve_effective_role_ids(
        effective_org_units=scopes,
        role_assignments=(
            RoleAssignmentDTO("opco_1", "role_active", expires_at=naive_future),
            RoleAssignmentDTO("opco_1", "role_expired", expires_at=naive_past),
        ),
        now_utc=now,
    )
    assert roles == frozenset({"role_active"})
