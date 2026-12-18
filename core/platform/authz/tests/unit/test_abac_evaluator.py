"""Unit tests for pure Layer 3 ABAC, ownership, and M2M evaluators."""

from __future__ import annotations

import pytest

from authz.domain import (
    PLATFORM_CAPABILITY_CATALOG,
    ActorType,
    AuthzEffect,
    AuthzReasonCode,
    AuthzRequest,
    PlatformCapability,
    PolicyEngineType,
    PolicyRuleDTO,
    PrincipalContext,
    ResourceContext,
    evaluate_abac_ownership,
    evaluate_abac_policy_rules,
    evaluate_m2m_guard,
)


@pytest.mark.unit
def test_abac_policy_evaluates_subject_patterns_attributes_cidr_classification() -> None:
    req = AuthzRequest(
        principal=PrincipalContext(
            user_id="usr_1",
            actor_type=ActorType.HUMAN,
            mfa_verified=True,
            client_ip="::ffff:10.1.2.3",
        ),
        target_org_unit_id="opco_1",
        action="ops:operator",
        resource=ResourceContext(
            resource_type="quarantine_batch",
            resource_id="ig_bat_1",
            classification="NERC_CIP_HIGH",
            attributes=(("vendor", "itron"),),
        ),
    )
    allow_rule = PolicyRuleDTO(
        rule_id="r_allow",
        org_unit_id="opco_1",
        engine=PolicyEngineType.ABAC,
        effect=AuthzEffect.ALLOW,
        resource_type_pattern="quarantine_*",
        action_pattern="ops:*",
        subject_patterns=("role:role_ops_operator",),
        priority=10,
        require_mfa=True,
        classification="NERC_CIP_HIGH",
        match_cidrs=("10.0.0.0/8",),
        resource_attributes=(("vendor", "itron"),),
    )
    res = evaluate_abac_policy_rules(
        request=req,
        rules=(allow_rule,),
        effective_role_ids=frozenset({"role_ops_operator"}),
    )
    assert res is not None
    assert res.is_allowed is True
    assert res.reason_code is AuthzReasonCode.ALLOWED_BY_ABAC_POLICY

    req_outside = AuthzRequest(
        principal=PrincipalContext(
            user_id="usr_1",
            actor_type=ActorType.HUMAN,
            mfa_verified=True,
            client_ip="192.168.1.5",
        ),
        target_org_unit_id="opco_1",
        action="ops:operator",
        resource=req.resource,
    )
    assert (
        evaluate_abac_policy_rules(
            request=req_outside,
            rules=(allow_rule,),
            effective_role_ids=frozenset({"role_ops_operator"}),
        )
        is None
    )


@pytest.mark.unit
def test_abac_ownership_grants_non_sensitive_blocks_sensitive() -> None:
    viewer_cap = PLATFORM_CAPABILITY_CATALOG[PlatformCapability.OPS_VIEWER.value]
    replay_cap = PLATFORM_CAPABILITY_CATALOG[PlatformCapability.OPS_REPLAY_ADMIN.value]
    req = AuthzRequest(
        principal=PrincipalContext(user_id="usr_owner"),
        target_org_unit_id="opco_1",
        action=PlatformCapability.OPS_VIEWER.value,
        resource=ResourceContext(resource_type="batch", owner_user_id="usr_owner"),
    )
    dec = evaluate_abac_ownership(req, capability=viewer_cap)
    assert dec is not None
    assert dec.reason_code is AuthzReasonCode.ALLOWED_BY_ABAC_OWNERSHIP

    # Sensitive capability cannot be granted by ownership alone
    assert evaluate_abac_ownership(req, capability=replay_cap) is None
    # Empty owner/user ID must never match
    empty_req = AuthzRequest(
        principal=PrincipalContext(user_id=""),
        target_org_unit_id="opco_1",
        action=PlatformCapability.OPS_VIEWER.value,
        resource=ResourceContext(resource_type="batch", owner_user_id=""),
    )
    assert evaluate_abac_ownership(empty_req, capability=viewer_cap) is None


@pytest.mark.unit
def test_m2m_guard_fails_closed_on_missing_org_or_unknown_capability() -> None:
    viewer_cap = PLATFORM_CAPABILITY_CATALOG[PlatformCapability.OPS_VIEWER.value]
    missing_bound = evaluate_m2m_guard(
        request=AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_1",
                actor_type=ActorType.MACHINE,
                bound_org_unit_id=None,
                token_scopes=("*",),
            ),
            target_org_unit_id="div_b",
            action="ops:viewer",
            resource=ResourceContext(resource_type="health"),
        ),
        capability=viewer_cap,
    )
    assert missing_bound.reason_code is AuthzReasonCode.DENIED_M2M_ORG_MISMATCH

    unknown_cap = evaluate_m2m_guard(
        request=AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_1",
                actor_type=ActorType.MACHINE,
                bound_org_unit_id="div_a",
                token_scopes=("*",),
            ),
            target_org_unit_id="div_a",
            action="custom:unregistered",
            resource=ResourceContext(resource_type="health"),
        ),
        capability=None,
    )
    assert unknown_cap.reason_code is AuthzReasonCode.DENIED_M2M_CAPABILITY_FORBIDDEN

    no_scope = evaluate_m2m_guard(
        request=AuthzRequest(
            principal=PrincipalContext(
                user_id="svc_1",
                actor_type=ActorType.MACHINE,
                bound_org_unit_id="div_a",
                token_scopes=("outages:read",),
            ),
            target_org_unit_id="div_a",
            action="ops:viewer",
            resource=ResourceContext(resource_type="health"),
        ),
        capability=viewer_cap,
    )
    assert no_scope.reason_code is AuthzReasonCode.DENIED_M2M_SCOPE_MISSING


@pytest.mark.unit
def test_policy_rule_dto_rejects_invalid_cidr() -> None:
    with pytest.raises(ValueError, match="Invalid CIDR"):
        PolicyRuleDTO(
            rule_id="bad_cidr",
            org_unit_id="opco_1",
            engine=PolicyEngineType.ABAC,
            effect=AuthzEffect.DENY,
            resource_type_pattern="*",
            action_pattern="*",
            excluded_cidrs=("not-a-cidr",),
        )


@pytest.mark.unit
def test_abac_excluded_cidrs_with_unknown_client_ip_fails_closed_for_allow() -> None:
    req = AuthzRequest(
        principal=PrincipalContext(user_id="usr_1", client_ip=None),
        target_org_unit_id="opco_1",
        action="ops:operator",
        resource=ResourceContext(resource_type="batch", resource_id="ig_bat_1"),
    )
    allow_rule = PolicyRuleDTO(
        rule_id="r_allow_except_untrusted",
        org_unit_id="opco_1",
        engine=PolicyEngineType.ABAC,
        effect=AuthzEffect.ALLOW,
        resource_type_pattern="batch",
        action_pattern="ops:operator",
        excluded_cidrs=("198.51.100.0/24",),
    )
    assert (
        evaluate_abac_policy_rules(request=req, rules=(allow_rule,), effective_role_ids=frozenset())
        is None
    )


@pytest.mark.unit
def test_abac_excluded_cidrs_with_unknown_client_ip_fires_for_deny() -> None:
    req = AuthzRequest(
        principal=PrincipalContext(user_id="usr_1", client_ip=None),
        target_org_unit_id="opco_1",
        action="ops:replay_admin",
        resource=ResourceContext(resource_type="replay_job", resource_id="ig_rep_1"),
    )
    deny_rule = PolicyRuleDTO(
        rule_id="r_deny_outside_vpn",
        org_unit_id="opco_1",
        engine=PolicyEngineType.ABAC,
        effect=AuthzEffect.DENY,
        resource_type_pattern="replay_job",
        action_pattern="ops:replay_admin",
        excluded_cidrs=("10.0.0.0/8",),
    )
    res = evaluate_abac_policy_rules(
        request=req, rules=(deny_rule,), effective_role_ids=frozenset()
    )
    assert res is not None
    assert res.is_allowed is False
    assert res.reason_code is AuthzReasonCode.DENIED_EXPLICIT_POLICY
