"""Unit tests for HybridLocalAuthorizationEngine scope isolation and per-request root org."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from authz import (
    AuthzReasonCode,
    AuthzRequest,
    HybridLocalAuthorizationEngine,
    InMemoryAuthzDirectory,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    MembershipDTO,
    MembershipScope,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PlatformCapability,
    PrincipalContext,
    PrincipalSnapshotDTO,
    ResourceContext,
    RoleAssignmentDTO,
    StandardPlatformRole,
)


def _org_node(org_unit_id: str) -> OrgUnitNodeDTO:
    return OrgUnitNodeDTO(
        org_unit_id=org_unit_id,
        name=org_unit_id,
        level=OrgUnitLevel.OPERATING_COMPANY,
        hierarchy_path=org_unit_id,
        status="active",
    )


@pytest.mark.unit
async def test_local_pdp_honors_per_request_required_root_org_unit_override() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    org_a = _org_node("org_a")
    org_b = _org_node("org_b")
    user = PrincipalSnapshotDTO(
        user_id="usr_1",
        memberships=(MembershipDTO("org_b", scope=MembershipScope.DIRECT),),
        role_assignments=(RoleAssignmentDTO("org_b", StandardPlatformRole.OPS_VIEWER.value),),
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(principals=(user,), org_units=(org_a, org_b)),
        required_root_org_unit_id="org_a",
        clock=lambda: now,
    )

    denied_under_org_a = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_1", token_issued_at=now),
            target_org_unit_id="org_b",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="workflows"),
            required_root_org_unit_id="org_a",
        )
    )
    assert denied_under_org_a.is_allowed is False
    assert denied_under_org_a.reason_code is AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER

    allowed_under_org_b = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_1", token_issued_at=now),
            target_org_unit_id="org_b",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="workflows"),
            required_root_org_unit_id="org_b",
        )
    )
    assert allowed_under_org_b.is_allowed is True


@pytest.mark.unit
async def test_local_pdp_isolates_cached_principals_across_isolation_scopes() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    org_a = _org_node("org_a")
    cache = L1LruPrincipalCache()
    cached_viewer = PrincipalSnapshotDTO(
        user_id="usr_shared",
        memberships=(MembershipDTO("org_a", scope=MembershipScope.DIRECT),),
        role_assignments=(RoleAssignmentDTO("org_a", StandardPlatformRole.OPS_VIEWER.value),),
    )
    cache.set_principal("usr_shared", cached_viewer, isolation_scope="scope_a")
    cache.set_org_unit_chain("org_a", (org_a,), isolation_scope="scope_a")

    empty_directory = InMemoryAuthzDirectory(principals=(), org_units=(org_a,))
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=cache,
        directory=empty_directory,
        clock=lambda: now,
    )

    decision_a = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_shared", token_issued_at=now),
            target_org_unit_id="org_a",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="workflows"),
            isolation_scope="scope_a",
        )
    )
    assert decision_a.is_allowed is True

    decision_b = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_shared", token_issued_at=now),
            target_org_unit_id="org_a",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="workflows"),
            isolation_scope="scope_b",
        )
    )
    assert decision_b.is_allowed is False
    assert decision_b.reason_code is AuthzReasonCode.DENIED_UNAUTHENTICATED
