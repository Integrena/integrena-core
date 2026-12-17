"""Unit tests for 4-Layer HybridLocalAuthorizationEngine (RBAC, ABAC, ReBAC, M2M, Fail-Closed)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest

from authz.adapters import (
    InMemoryAuthzDirectory,
    InMemoryGlobalAuthzCatalog,
    InMemoryResourceGrantRepository,
    L1LruPrincipalCache,
)
from authz.domain import (
    ActorType,
    AuthzEffect,
    AuthzObligation,
    AuthzReasonCode,
    AuthzRequest,
    CapabilityDescriptor,
    GrantSubjectType,
    MembershipDTO,
    MembershipScope,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PlatformCapability,
    PolicyEngineType,
    PolicyRuleDTO,
    PrincipalContext,
    PrincipalSnapshotDTO,
    ResourceContext,
    ResourceGrantDTO,
    RoleAssignmentDTO,
    RoleDefinitionDTO,
    StandardPlatformRole,
    UserStatus,
)
from authz.engine import HybridLocalAuthorizationEngine


def _build_base_org_nodes() -> tuple[OrgUnitNodeDTO, OrgUnitNodeDTO]:
    opco = OrgUnitNodeDTO("opco_1", "Acme Power", OrgUnitLevel.OPERATING_COMPANY, "opco_1")
    div = OrgUnitNodeDTO("div_east", "East Division", OrgUnitLevel.DIVISION, "opco_1.div_east")
    return (opco, div)


class _BrokenDirectory:
    async def get_principal_snapshot(self, user_id: str) -> PrincipalSnapshotDTO | None:
        _ = user_id
        raise RuntimeError("PostgreSQL directory connection lost")

    async def get_org_unit_ancestor_chain(self, org_unit_id: str) -> tuple[OrgUnitNodeDTO, ...]:
        _ = org_unit_id
        raise RuntimeError("PostgreSQL directory connection lost")

    async def get_roles_by_ids(self, role_ids: Sequence[str]) -> dict[str, RoleDefinitionDTO]:
        _ = role_ids
        raise RuntimeError("PostgreSQL directory connection lost")


@pytest.mark.unit
async def test_local_pdp_grants_hierarchical_subtree_rbac_role() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco, div = _build_base_org_nodes()
    user = PrincipalSnapshotDTO(
        user_id="usr_ops_1",
        memberships=(MembershipDTO("opco_1", scope=MembershipScope.SUBTREE),),
        role_assignments=(RoleAssignmentDTO("opco_1", StandardPlatformRole.OPS_OPERATOR.value),),
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(principals=(user,), org_units=(opco, div)),
        clock=lambda: now,
    )
    decision = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_ops_1", token_issued_at=now),
            target_org_unit_id="div_east",
            action=PlatformCapability.OPS_OPERATOR.value,
            resource=ResourceContext(resource_type="quarantine_batch", resource_id="ig_bat_1"),
        )
    )
    assert decision.is_allowed is True
    assert decision.reason_code is AuthzReasonCode.ALLOWED_BY_RBAC


@pytest.mark.unit
async def test_local_pdp_explicit_abac_deny_outside_vpn_overrides_rbac_allow() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco, div = _build_base_org_nodes()
    user = PrincipalSnapshotDTO(
        user_id="usr_admin_1",
        memberships=(MembershipDTO("opco_1", scope=MembershipScope.SUBTREE),),
        role_assignments=(
            RoleAssignmentDTO("opco_1", StandardPlatformRole.OPS_REPLAY_ADMIN.value),
        ),
    )
    # Explicit DENY attached to target div_east (outside VPN excluded_cidrs) must fire even though
    # user's membership is on opco_1!
    deny_rule = PolicyRuleDTO(
        rule_id="rule_deny_replay_outside_vpn",
        org_unit_id="div_east",
        engine=PolicyEngineType.ABAC,
        effect=AuthzEffect.DENY,
        resource_type_pattern="replay*",
        action_pattern="ops:replay_admin",
        subject_patterns=("*",),
        priority=10,
        excluded_cidrs=("10.0.0.0/8",),
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(policy_rules=(deny_rule,)),
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(principals=(user,), org_units=(opco, div)),
        clock=lambda: now,
    )
    decision_outside = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(
                user_id="usr_admin_1",
                client_ip="198.51.100.7",
                token_issued_at=now,
            ),
            target_org_unit_id="div_east",
            action=PlatformCapability.OPS_REPLAY_ADMIN.value,
            resource=ResourceContext(resource_type="replay_job", resource_id="ig_rep_1"),
        )
    )
    assert decision_outside.is_allowed is False
    assert decision_outside.reason_code is AuthzReasonCode.DENIED_EXPLICIT_POLICY
    assert decision_outside.matched_rule_id == "rule_deny_replay_outside_vpn"

    # Inside VPN (including IPv4-mapped IPv6) -> DENY rule does not match -> RBAC ALLOW succeeds
    decision_vpn = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(
                user_id="usr_admin_1",
                client_ip="::ffff:10.20.30.40",
                token_issued_at=now,
            ),
            target_org_unit_id="div_east",
            action=PlatformCapability.OPS_REPLAY_ADMIN.value,
            resource=ResourceContext(resource_type="replay_job", resource_id="ig_rep_1"),
        )
    )
    assert decision_vpn.is_allowed is True


@pytest.mark.unit
async def test_local_pdp_parent_opco_deny_cannot_be_bypassed_by_direct_division_member() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco = OrgUnitNodeDTO("opco_1", "Acme Power", OrgUnitLevel.OPERATING_COMPANY, "opco_1")
    div = OrgUnitNodeDTO(
        "div_east",
        "East Division",
        OrgUnitLevel.DIVISION,
        "opco_1.div_east",
        block_parent_inheritance=True,
    )
    user = PrincipalSnapshotDTO(
        user_id="usr_div_only",
        memberships=(MembershipDTO("div_east", scope=MembershipScope.DIRECT),),
        role_assignments=(
            RoleAssignmentDTO("div_east", StandardPlatformRole.OPS_REPLAY_ADMIN.value),
        ),
    )
    opco_deny = PolicyRuleDTO(
        rule_id="rule_opco_freeze",
        org_unit_id="opco_1",
        engine=PolicyEngineType.ABAC,
        effect=AuthzEffect.DENY,
        resource_type_pattern="*",
        action_pattern="ops:replay_admin",
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(policy_rules=(opco_deny,)),
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(principals=(user,), org_units=(opco, div)),
        clock=lambda: now,
    )
    decision = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_div_only", token_issued_at=now),
            target_org_unit_id="div_east",
            action=PlatformCapability.OPS_REPLAY_ADMIN.value,
            resource=ResourceContext(resource_type="replay_job", resource_id="ig_rep_1"),
        )
    )
    assert decision.is_allowed is False
    assert decision.reason_code is AuthzReasonCode.DENIED_EXPLICIT_POLICY
    assert decision.matched_rule_id == "rule_opco_freeze"


@pytest.mark.unit
async def test_local_pdp_enforces_jti_revocation_watermark_fail_closed() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco = OrgUnitNodeDTO(
        "opco_1",
        "Acme Power",
        OrgUnitLevel.OPERATING_COMPANY,
        "opco_1",
        tokens_valid_after=now - timedelta(minutes=5),
    )
    user = PrincipalSnapshotDTO(
        user_id="usr_1",
        memberships=(MembershipDTO("opco_1", scope=MembershipScope.DIRECT),),
        role_assignments=(RoleAssignmentDTO("opco_1", StandardPlatformRole.OPS_VIEWER.value),),
    )
    cache = L1LruPrincipalCache()
    cache.revoke_jti("jti_revoked")
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=cache,
        directory=InMemoryAuthzDirectory(principals=(user,), org_units=(opco,)),
        clock=lambda: now,
    )
    revoked = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_1", jti="jti_revoked", token_issued_at=now),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="health"),
        )
    )
    assert revoked.reason_code is AuthzReasonCode.DENIED_TOKEN_REVOKED

    # Missing token_issued_at fails closed when tokens_valid_after is set
    missing_iat = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_1", jti="jti_no_iat", token_issued_at=None),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="health"),
        )
    )
    assert missing_iat.reason_code is AuthzReasonCode.DENIED_TOKEN_REVOKED


@pytest.mark.unit
async def test_local_pdp_evaluates_m2m_explicit_deny_guardrail() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco, div = _build_base_org_nodes()
    m2m_deny = PolicyRuleDTO(
        rule_id="rule_deny_machine_batch",
        org_unit_id="opco_1",
        engine=PolicyEngineType.ABAC,
        effect=AuthzEffect.DENY,
        resource_type_pattern="batch",
        action_pattern="ops:viewer",
        subject_patterns=("actor:MACHINE",),
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(policy_rules=(m2m_deny,)),
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(org_units=(opco, div)),
        clock=lambda: now,
    )
    allowed = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_monitor",
                actor_type=ActorType.MACHINE,
                bound_org_unit_id="opco_1",
                token_scopes=("ops:viewer",),
            ),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="health"),
        )
    )
    assert allowed.is_allowed is True
    assert allowed.reason_code is AuthzReasonCode.ALLOWED_BY_M2M_SCOPE

    denied_by_abac = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_monitor",
                actor_type=ActorType.MACHINE,
                bound_org_unit_id="opco_1",
                token_scopes=("ops:viewer",),
            ),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="batch"),
        )
    )
    assert denied_by_abac.is_allowed is False
    assert denied_by_abac.reason_code is AuthzReasonCode.DENIED_EXPLICIT_POLICY

    forbidden = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_monitor",
                actor_type=ActorType.MACHINE,
                bound_org_unit_id="opco_1",
                token_scopes=("*",),
            ),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_REPLAY_ADMIN.value,
            resource=ResourceContext(resource_type="replay"),
        )
    )
    assert forbidden.is_allowed is False
    assert forbidden.reason_code is AuthzReasonCode.DENIED_M2M_CAPABILITY_FORBIDDEN


@pytest.mark.unit
async def test_local_pdp_enforces_suspension_before_step_up_mfa() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco, _ = _build_base_org_nodes()
    suspended = PrincipalSnapshotDTO(
        user_id="usr_susp_mfa",
        status=UserStatus.SUSPENDED,
        memberships=(MembershipDTO("opco_1", scope=MembershipScope.DIRECT),),
        role_assignments=(
            RoleAssignmentDTO("opco_1", StandardPlatformRole.OPS_REPLAY_ADMIN.value),
        ),
    )
    active = PrincipalSnapshotDTO(
        user_id="usr_active_mfa",
        memberships=(MembershipDTO("opco_1", scope=MembershipScope.DIRECT),),
        role_assignments=(
            RoleAssignmentDTO("opco_1", StandardPlatformRole.OPS_REPLAY_ADMIN.value),
        ),
    )
    catalog = InMemoryGlobalAuthzCatalog(
        capabilities={
            PlatformCapability.OPS_REPLAY_ADMIN.value: CapabilityDescriptor(
                code=PlatformCapability.OPS_REPLAY_ADMIN.value,
                display_name="Replay Admin",
                description="MFA required",
                is_sensitive=True,
                requires_mfa=True,
                machine_allowed=False,
            )
        }
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=catalog,
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(principals=(suspended, active), org_units=(opco,)),
        clock=lambda: now,
    )
    susp_dec = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_susp_mfa", mfa_verified=False),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_REPLAY_ADMIN.value,
            resource=ResourceContext(resource_type="replay"),
        )
    )
    assert susp_dec.reason_code is AuthzReasonCode.DENIED_ACCOUNT_SUSPENDED

    mfa_dec = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_active_mfa", mfa_verified=False),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_REPLAY_ADMIN.value,
            resource=ResourceContext(resource_type="replay"),
        )
    )
    assert mfa_dec.reason_code is AuthzReasonCode.DENIED_STEP_UP_MFA_REQUIRED
    assert mfa_dec.obligations == (AuthzObligation.REQUIRE_MFA_STEP_UP,)


@pytest.mark.unit
async def test_local_pdp_rebac_viewer_does_not_escalate_to_security_auditor() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco, _ = _build_base_org_nodes()
    user = PrincipalSnapshotDTO(
        user_id="usr_contractor",
        memberships=(MembershipDTO("opco_1", scope=MembershipScope.DIRECT),),
        role_assignments=(RoleAssignmentDTO("opco_1", "role_empty"),),
    )
    custom_role = RoleDefinitionDTO("role_empty", "Empty", capabilities=frozenset())
    grants = InMemoryResourceGrantRepository(
        (
            ResourceGrantDTO(
                grant_id="grt_1",
                org_unit_id="opco_1",
                subject_type=GrantSubjectType.USER,
                subject_id="usr_contractor",
                resource_type="batch",
                resource_id="ig_bat_42",
                relation="viewer",
            ),
        )
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(
            principals=(user,), org_units=(opco,), roles=(custom_role,)
        ),
        resource_grants=grants,
        clock=lambda: now,
    )
    allowed = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_contractor"),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="batch", resource_id="ig_bat_42"),
        )
    )
    assert allowed.is_allowed is True
    assert allowed.reason_code is AuthzReasonCode.ALLOWED_BY_REBAC_GRANT

    denied_auditor = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_contractor"),
            target_org_unit_id="opco_1",
            action=PlatformCapability.SECURITY_AUDITOR.value,
            resource=ResourceContext(resource_type="batch", resource_id="ig_bat_42"),
        )
    )
    assert denied_auditor.is_allowed is False
    assert denied_auditor.reason_code is AuthzReasonCode.DENIED_MISSING_CAPABILITY


@pytest.mark.unit
async def test_local_pdp_fails_closed_with_pdp_unavailable_on_directory_error() -> None:
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=L1LruPrincipalCache(),
        directory=_BrokenDirectory(),
    )
    decision = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_1"),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_VIEWER.value,
            resource=ResourceContext(resource_type="health"),
        )
    )
    assert decision.is_allowed is False
    assert decision.reason_code is AuthzReasonCode.DENIED_PDP_UNAVAILABLE


@pytest.mark.unit
async def test_local_pdp_rebac_deny_with_empty_actions_blocks_all_capabilities() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    opco, _ = _build_base_org_nodes()
    user = PrincipalSnapshotDTO(
        user_id="usr_admin_blocked",
        memberships=(MembershipDTO("opco_1", scope=MembershipScope.DIRECT),),
        role_assignments=(
            RoleAssignmentDTO("opco_1", StandardPlatformRole.OPS_REPLAY_ADMIN.value),
        ),
    )
    deny_grant = ResourceGrantDTO(
        grant_id="grt_deny_1",
        org_unit_id="opco_1",
        subject_type=GrantSubjectType.USER,
        subject_id="usr_admin_blocked",
        resource_type="replay_job",
        resource_id="ig_rep_locked",
        relation="blocked",
        effect=AuthzEffect.DENY,
        allowed_actions=(),
    )
    engine = HybridLocalAuthorizationEngine(
        catalog=InMemoryGlobalAuthzCatalog(),
        cache=L1LruPrincipalCache(),
        directory=InMemoryAuthzDirectory(principals=(user,), org_units=(opco,)),
        resource_grants=InMemoryResourceGrantRepository((deny_grant,)),
        clock=lambda: now,
    )
    decision = await engine.evaluate(
        AuthzRequest(
            principal=PrincipalContext(user_id="usr_admin_blocked", token_issued_at=now),
            target_org_unit_id="opco_1",
            action=PlatformCapability.OPS_REPLAY_ADMIN.value,
            resource=ResourceContext(resource_type="replay_job", resource_id="ig_rep_locked"),
        )
    )
    assert decision.is_allowed is False
    assert decision.reason_code is AuthzReasonCode.DENIED_EXPLICIT_REBAC_GRANT
    assert decision.matched_rule_id == "grt_deny_1"
