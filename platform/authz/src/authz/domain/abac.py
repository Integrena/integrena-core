"""Pure zero-I/O ABAC, M2M, and ownership evaluators for Single-Tenant Utility Local PDP."""

from __future__ import annotations

import fnmatch
import ipaddress
from collections.abc import Sequence

from authz.domain.dtos import (
    AuthzDecision,
    AuthzRequest,
    PolicyRuleDTO,
)
from authz.domain.enums import (
    ActorType,
    AuthzEffect,
    AuthzReasonCode,
    PolicyEngineType,
)
from authz.domain.roles import CapabilityDescriptor


def evaluate_m2m_guard(
    *,
    request: AuthzRequest,
    capability: CapabilityDescriptor | None,
) -> AuthzDecision:
    """Layer 1 fail-closed guard for MACHINE / SERVICE_ACCOUNT principals."""
    principal = request.principal
    if (
        not principal.bound_org_unit_id
        or not principal.bound_org_unit_id.strip()
        or principal.bound_org_unit_id.strip() != request.target_org_unit_id
    ):
        return AuthzDecision(
            effect=AuthzEffect.DENY,
            reason_code=AuthzReasonCode.DENIED_M2M_ORG_MISMATCH,
        )
    if capability is None or not capability.machine_allowed:
        return AuthzDecision(
            effect=AuthzEffect.DENY,
            reason_code=AuthzReasonCode.DENIED_M2M_CAPABILITY_FORBIDDEN,
        )
    for scope in principal.token_scopes:
        if scope == "*" or fnmatch.fnmatchcase(request.action, scope):
            return AuthzDecision(
                effect=AuthzEffect.ALLOW,
                reason_code=AuthzReasonCode.ALLOWED_BY_M2M_SCOPE,
            )
    return AuthzDecision(
        effect=AuthzEffect.DENY,
        reason_code=AuthzReasonCode.DENIED_M2M_SCOPE_MISSING,
    )


def evaluate_abac_ownership(
    request: AuthzRequest,
    *,
    capability: CapabilityDescriptor | None = None,
) -> AuthzDecision | None:
    """O(1) Layer 3 ownership allow for non-sensitive actions when principal owns the resource."""
    if capability is None or capability.is_sensitive:
        return None
    owner_id = request.resource.owner_user_id
    principal_id = request.principal.user_id.strip()
    if not owner_id or not owner_id.strip() or not principal_id:
        return None
    if owner_id.strip() == principal_id:
        return AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_ABAC_OWNERSHIP,
        )
    return None


def _parse_normalized_ip(
    client_ip: str | None,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    if not client_ip or not client_ip.strip():
        return None
    try:
        addr = ipaddress.ip_address(client_ip.strip())
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return addr.ipv4_mapped
    return addr


def _ip_in_cidrs(
    addr: ipaddress.IPv4Address | ipaddress.IPv6Address | None,
    cidrs: Sequence[str],
) -> bool:
    if addr is None:
        return False
    for cidr in cidrs:
        try:
            network = ipaddress.ip_network(cidr.strip(), strict=False)
        except ValueError:
            continue
        if addr.version == network.version and addr in network:
            return True
    return False


def _matches_ip_conditions(
    client_ip: str | None,
    *,
    effect: AuthzEffect,
    match_cidrs: Sequence[str],
    excluded_cidrs: Sequence[str],
) -> bool:
    if not match_cidrs and not excluded_cidrs:
        return True
    addr = _parse_normalized_ip(client_ip)
    if addr is None:
        if match_cidrs:
            return False
        # Fail-closed when client IP is missing/unparseable: DENY fires, ALLOW does not.
        return effect is AuthzEffect.DENY
    if match_cidrs and not _ip_in_cidrs(addr, match_cidrs):
        return False
    return not (excluded_cidrs and _ip_in_cidrs(addr, excluded_cidrs))


def _matches_resource_attributes(
    resource_attrs: tuple[tuple[str, str], ...],
    required_attrs: tuple[tuple[str, str], ...],
) -> bool:
    if not required_attrs:
        return True
    attr_map = dict(resource_attrs)
    return all(attr_map.get(k) == v for k, v in required_attrs)


def _rule_matches_subject(
    rule: PolicyRuleDTO,
    *,
    user_id: str,
    actor_type: ActorType,
    role_ids: frozenset[str],
) -> bool:
    for pattern in rule.subject_patterns:
        if pattern == "*":
            return True
        if pattern == f"user:{user_id}":
            return True
        if pattern == f"actor:{actor_type.value}":
            return True
        if pattern.startswith("role:") and pattern[5:] in role_ids:
            return True
    return False


def _rule_matches_conditions(rule: PolicyRuleDTO, request: AuthzRequest) -> bool:
    if rule.require_mfa and not request.principal.mfa_verified:
        return False
    if rule.classification is not None and request.resource.classification != rule.classification:
        return False
    if not _matches_ip_conditions(
        request.principal.client_ip,
        effect=rule.effect,
        match_cidrs=rule.match_cidrs,
        excluded_cidrs=rule.excluded_cidrs,
    ):
        return False
    return _matches_resource_attributes(
        request.resource.attributes,
        rule.resource_attributes,
    )


def evaluate_abac_policy_rules(
    *,
    request: AuthzRequest,
    rules: Sequence[PolicyRuleDTO],
    effective_role_ids: frozenset[str],
) -> AuthzDecision | None:
    """Evaluate active Layer 3 ABAC rules in ascending priority order (Explicit DENY wins)."""
    active_rules = sorted(
        (r for r in rules if r.is_active and r.engine is PolicyEngineType.ABAC),
        key=lambda r: (r.priority, r.rule_id),
    )
    first_allow: AuthzDecision | None = None
    for rule in active_rules:
        if not fnmatch.fnmatchcase(request.resource.resource_type, rule.resource_type_pattern):
            continue
        if not fnmatch.fnmatchcase(request.action, rule.action_pattern):
            continue
        if not _rule_matches_subject(
            rule,
            user_id=request.principal.user_id,
            actor_type=request.principal.actor_type,
            role_ids=effective_role_ids,
        ):
            continue
        if not _rule_matches_conditions(rule, request):
            continue

        if rule.effect is AuthzEffect.DENY:
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_EXPLICIT_POLICY,
                matched_rule_id=rule.rule_id,
            )
        if first_allow is None:
            first_allow = AuthzDecision(
                effect=AuthzEffect.ALLOW,
                reason_code=AuthzReasonCode.ALLOWED_BY_ABAC_POLICY,
                matched_rule_id=rule.rule_id,
            )
    return first_allow
