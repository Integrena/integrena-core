"""4-Layer Hybrid Local PDP Authorization Engine (Explicit DENY > Explicit ALLOW > Implicit DENY)."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime

import structlog

from authz.domain import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzObligation,
    AuthzReasonCode,
    AuthzRequest,
    CapabilityDescriptor,
    GrantSubjectType,
    OrgUnitNodeDTO,
    PlatformCapability,
    PrincipalSnapshotDTO,
    ResourceGrantDTO,
    RoleDefinitionDTO,
    UserStatus,
    evaluate_abac_ownership,
    evaluate_abac_policy_rules,
    evaluate_m2m_guard,
    resolve_effective_org_unit_scopes,
    resolve_effective_role_ids,
    resolve_inheritable_ancestors,
    to_aware_utc,
)
from authz.ports import (
    AuthzDirectoryPort,
    GlobalAuthzCatalogPort,
    PrincipalCachePort,
    ResourceGrantRepositoryPort,
)

logger = structlog.get_logger(__name__)

# Explicit full-capability allowlists per ReBAC relation name.
# Sensitive capabilities (ops:replay_admin, security:auditor) MUST be named explicitly
# in grant.allowed_actions and are NEVER granted implicitly via generic relation names.
_RELATION_CAPABILITIES: dict[str, frozenset[str]] = {
    "owner": frozenset(
        {
            PlatformCapability.OPS_VIEWER.value,
            PlatformCapability.OPS_OPERATOR.value,
        }
    ),
    "editor": frozenset(
        {
            PlatformCapability.OPS_VIEWER.value,
            PlatformCapability.OPS_OPERATOR.value,
        }
    ),
    "viewer": frozenset(
        {
            PlatformCapability.OPS_VIEWER.value,
        }
    ),
}


def _is_token_revoked(
    token_issued_at: datetime | None,
    tokens_valid_after: datetime | None,
) -> bool:
    """Fail-closed revocation check comparing token ``iat`` against ``tokens_valid_after``."""
    if tokens_valid_after is None:
        return False
    if token_issued_at is None:
        return True
    issued_utc = to_aware_utc(token_issued_at)
    # JWT iat claims have 1-second integer resolution; truncate watermark microseconds so tokens
    # minted in the same second as revocation are not falsely rejected while granting zero future skew.
    valid_after_utc = to_aware_utc(tokens_valid_after).replace(microsecond=0)
    return issued_utc < valid_after_utc


def _grant_matches_action(grant: ResourceGrantDTO, action: str) -> bool:
    if grant.allowed_actions:
        return "*" in grant.allowed_actions or action in grant.allowed_actions
    if grant.effect is AuthzEffect.DENY:
        # Fail closed: explicit DENY without narrowed allowed_actions blocks all actions.
        return True
    allowed_caps = _RELATION_CAPABILITIES.get(grant.relation.strip().lower(), frozenset())
    return action in allowed_caps


class HybridLocalAuthorizationEngine:
    """In-process 4-Layer Local PDP for single-tenant cell hierarchies.

    - Layer 1: JTI revocation, org-unit ancestor health & leaf integrity, M2M guard,
      principal directory health, step-up MFA.
    - Layer 2: Hierarchical ltree RBAC/PBAC (DIRECT/SUBTREE + block_parent_inheritance).
    - Layer 3: Pure ABAC policy rules (target + ancestor Explicit DENY cannot be bypassed)
      + non-sensitive O(1) resource ownership.
    - Layer 4: Indexed ReBAC resource grants (chain-wide Explicit DENY > inheritable ALLOW).
    - Cross-layer reconciliation: Explicit DENY > Explicit ALLOW > Implicit DENY.
    - Fail-closed boundary: any unexpected directory/cache error returns AUTHZ_UNAVAILABLE (503).
    """

    def __init__(
        self,
        *,
        catalog: GlobalAuthzCatalogPort,
        cache: PrincipalCachePort,
        directory: AuthzDirectoryPort,
        resource_grants: ResourceGrantRepositoryPort | None = None,
        required_root_org_unit_id: str | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._catalog = catalog
        self._cache = cache
        self._directory = directory
        self._resource_grants = resource_grants
        clean_root = required_root_org_unit_id.strip() if required_root_org_unit_id else ""
        self._required_root_org_unit_id: str | None = clean_root or None
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    async def _load_org_unit_chain(
        self, org_unit_id: str, *, isolation_scope: str
    ) -> tuple[OrgUnitNodeDTO, ...]:
        cached = self._cache.get_org_unit_chain(org_unit_id, isolation_scope=isolation_scope)
        if cached is not None:
            return cached
        chain = await self._directory.get_org_unit_ancestor_chain(org_unit_id)
        if chain and chain[-1].org_unit_id == org_unit_id:
            self._cache.set_org_unit_chain(org_unit_id, chain, isolation_scope=isolation_scope)
            return chain
        return ()

    async def _load_principal_snapshot(
        self, user_id: str, *, isolation_scope: str
    ) -> PrincipalSnapshotDTO | None:
        cached = self._cache.get_principal(user_id, isolation_scope=isolation_scope)
        if cached is not None:
            return cached
        snapshot = await self._directory.get_principal_snapshot(user_id)
        if snapshot is not None:
            self._cache.set_principal(user_id, snapshot, isolation_scope=isolation_scope)
        return snapshot

    async def _load_role_definitions(
        self, role_ids: frozenset[str], *, isolation_scope: str
    ) -> tuple[RoleDefinitionDTO, ...]:
        resolved: list[RoleDefinitionDTO] = []
        missing: list[str] = []
        for role_id in sorted(role_ids):
            sys_role = self._catalog.get_system_role(role_id)
            if sys_role is not None:
                resolved.append(sys_role)
                continue
            cached = self._cache.get_role(role_id, isolation_scope=isolation_scope)
            if cached is not None:
                resolved.append(cached)
                continue
            missing.append(role_id)
        if missing:
            fetched = await self._directory.get_roles_by_ids(missing)
            for role_id, role_def in fetched.items():
                self._cache.set_role(role_id, role_def, isolation_scope=isolation_scope)
                resolved.append(role_def)
        return tuple(resolved)

    @staticmethod
    def _evaluate_role_capabilities(
        roles: Sequence[RoleDefinitionDTO],
        action: str,
    ) -> AuthzDecision | None:
        allowed = False
        for role in roles:
            if action in role.deny_capabilities or "*" in role.deny_capabilities:
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_EXPLICIT_POLICY,
                    matched_rule_id=f"role_deny:{role.role_id}",
                )
            if action in role.capabilities or "*" in role.capabilities:
                allowed = True
        if allowed:
            return AuthzDecision(
                effect=AuthzEffect.ALLOW,
                reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            )
        return None

    async def _evaluate_rebac_explicit_denies(
        self,
        *,
        request: AuthzRequest,
        all_chain_org_ids: frozenset[str],
        effective_role_ids: frozenset[str],
        now_utc: datetime,
    ) -> AuthzDecision | None:
        if self._resource_grants is None or not request.resource.resource_id:
            return None
        grants = await self._resource_grants.find_matching_grants(
            org_unit_ids=all_chain_org_ids,
            resource_type=request.resource.resource_type,
            resource_id=request.resource.resource_id,
            user_id=request.principal.user_id,
            role_ids=effective_role_ids,
        )
        for grant in grants:
            if grant.effect is not AuthzEffect.DENY:
                continue
            if grant.expires_at is not None and to_aware_utc(grant.expires_at) <= now_utc:
                continue
            if _grant_matches_action(grant, request.action):
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_EXPLICIT_REBAC_GRANT,
                    matched_rule_id=grant.grant_id,
                )
        return None

    async def _evaluate_rebac_grants(
        self,
        *,
        request: AuthzRequest,
        all_chain_org_ids: frozenset[str],
        inheritable_org_ids: frozenset[str],
        effective_org_units: frozenset[str],
        effective_role_ids: frozenset[str],
        now_utc: datetime,
    ) -> AuthzDecision | None:
        if self._resource_grants is None or not request.resource.resource_id:
            return None
        grants = await self._resource_grants.find_matching_grants(
            org_unit_ids=all_chain_org_ids,
            resource_type=request.resource.resource_type,
            resource_id=request.resource.resource_id,
            user_id=request.principal.user_id,
            role_ids=effective_role_ids,
        )
        first_allow: AuthzDecision | None = None
        for grant in grants:
            if grant.expires_at is not None and to_aware_utc(grant.expires_at) <= now_utc:
                continue
            if not _grant_matches_action(grant, request.action):
                continue
            if grant.effect is AuthzEffect.DENY:
                # Explicit DENY applies across the entire ancestor chain (cannot be bypassed).
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_EXPLICIT_REBAC_GRANT,
                    matched_rule_id=grant.grant_id,
                )
            if grant.org_unit_id not in inheritable_org_ids:
                continue
            if (
                grant.subject_type is GrantSubjectType.ORG_UNIT
                and grant.subject_id not in effective_org_units
            ):
                continue
            if first_allow is None:
                first_allow = AuthzDecision(
                    effect=AuthzEffect.ALLOW,
                    reason_code=AuthzReasonCode.ALLOWED_BY_REBAC_GRANT,
                    matched_rule_id=grant.grant_id,
                )
        return first_allow

    def _evaluate_abac_explicit_denies(
        self,
        *,
        request: AuthzRequest,
        all_chain_org_ids: frozenset[str],
        effective_role_ids: frozenset[str],
    ) -> AuthzDecision | None:
        chain_rules = self._catalog.get_policy_rules(all_chain_org_ids)
        deny_rules = tuple(r for r in chain_rules if r.effect is AuthzEffect.DENY)
        return evaluate_abac_policy_rules(
            request=request,
            rules=deny_rules,
            effective_role_ids=effective_role_ids,
        )

    def _evaluate_abac_layered(
        self,
        *,
        request: AuthzRequest,
        all_chain_org_ids: frozenset[str],
        inheritable_org_ids: frozenset[str],
        effective_role_ids: frozenset[str],
    ) -> AuthzDecision | None:
        """Evaluate Explicit DENY rules across the entire org chain and ALLOW rules across inheritable scope."""
        deny_decision = self._evaluate_abac_explicit_denies(
            request=request,
            all_chain_org_ids=all_chain_org_ids,
            effective_role_ids=effective_role_ids,
        )
        if deny_decision is not None and deny_decision.effect is AuthzEffect.DENY:
            return deny_decision
        chain_rules = self._catalog.get_policy_rules(all_chain_org_ids)
        allow_rules = tuple(
            r
            for r in chain_rules
            if r.effect is AuthzEffect.ALLOW and r.org_unit_id in inheritable_org_ids
        )
        return evaluate_abac_policy_rules(
            request=request,
            rules=allow_rules,
            effective_role_ids=effective_role_ids,
        )

    async def _evaluate_m2m_pipeline(
        self,
        *,
        request: AuthzRequest,
        capability: CapabilityDescriptor | None,
        all_chain_org_ids: frozenset[str],
        inheritable_chain: tuple[OrgUnitNodeDTO, ...],
        now_utc: datetime,
    ) -> AuthzDecision:
        m2m_decision = evaluate_m2m_guard(request=request, capability=capability)
        if not m2m_decision.is_allowed:
            return m2m_decision

        effective_role_ids: frozenset[str] = frozenset()
        principal = request.principal
        if principal.actor_type is ActorType.SERVICE_ACCOUNT:
            snapshot = await self._load_principal_snapshot(
                principal.user_id, isolation_scope=request.isolation_scope
            )
            if snapshot is None:
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_UNAUTHENTICATED,
                )
            if snapshot.status is not UserStatus.ACTIVE:
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_ACCOUNT_SUSPENDED,
                )
            if _is_token_revoked(principal.token_issued_at, snapshot.tokens_valid_after):
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_TOKEN_REVOKED,
                )
            effective_org_units = resolve_effective_org_unit_scopes(
                target_org_unit_id=request.target_org_unit_id,
                inheritable_chain=inheritable_chain,
                memberships=snapshot.memberships,
                now_utc=now_utc,
            )
            effective_role_ids = resolve_effective_role_ids(
                effective_org_units=effective_org_units,
                role_assignments=snapshot.role_assignments,
                now_utc=now_utc,
            )
            role_defs = await self._load_role_definitions(
                effective_role_ids, isolation_scope=request.isolation_scope
            )
            rbac_decision = self._evaluate_role_capabilities(role_defs, request.action)
            if rbac_decision is not None and not rbac_decision.is_allowed:
                return AuthzDecision(
                    effect=rbac_decision.effect,
                    reason_code=rbac_decision.reason_code,
                    matched_rule_id=rbac_decision.matched_rule_id,
                    effective_role_ids=tuple(sorted(effective_role_ids)),
                )

        # Explicit DENY > Explicit ALLOW invariant applies to M2M / Service Accounts too.
        abac_deny = self._evaluate_abac_explicit_denies(
            request=request,
            all_chain_org_ids=all_chain_org_ids,
            effective_role_ids=effective_role_ids,
        )
        if abac_deny is not None:
            return AuthzDecision(
                effect=abac_deny.effect,
                reason_code=abac_deny.reason_code,
                matched_rule_id=abac_deny.matched_rule_id,
                effective_role_ids=tuple(sorted(effective_role_ids)),
            )

        rebac_deny = await self._evaluate_rebac_explicit_denies(
            request=request,
            all_chain_org_ids=all_chain_org_ids,
            effective_role_ids=effective_role_ids,
            now_utc=now_utc,
        )
        if rebac_deny is not None:
            return AuthzDecision(
                effect=rebac_deny.effect,
                reason_code=rebac_deny.reason_code,
                matched_rule_id=rebac_deny.matched_rule_id,
                effective_role_ids=tuple(sorted(effective_role_ids)),
            )

        return AuthzDecision(
            effect=m2m_decision.effect,
            reason_code=m2m_decision.reason_code,
            matched_rule_id=m2m_decision.matched_rule_id,
            obligations=m2m_decision.obligations,
            effective_role_ids=tuple(sorted(effective_role_ids)),
        )

    async def _evaluate_pipeline(self, request: AuthzRequest) -> AuthzDecision:
        now_utc = to_aware_utc(self._clock())
        principal = request.principal

        # Layer 1.1: JTI revocation (fail-closed on cache overflow per isolation scope)
        if principal.jti and self._cache.is_jti_revoked(
            principal.jti, isolation_scope=request.isolation_scope
        ):
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_TOKEN_REVOKED,
            )

        # Layer 1.2: Org-unit ltree ancestor chain health, leaf integrity & global revocation
        org_chain = await self._load_org_unit_chain(
            request.target_org_unit_id, isolation_scope=request.isolation_scope
        )
        if not org_chain or org_chain[-1].org_unit_id != request.target_org_unit_id:
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_ORG_UNIT_NOT_FOUND,
            )
        effective_root = (
            request.required_root_org_unit_id.strip()
            if request.required_root_org_unit_id and request.required_root_org_unit_id.strip()
            else self._required_root_org_unit_id
        )
        if effective_root is not None and org_chain[0].org_unit_id != effective_root:
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER,
            )
        for node in org_chain:
            if node.status.strip().lower() != "active":
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_ORG_UNIT_SUSPENDED,
                )
            if _is_token_revoked(principal.token_issued_at, node.tokens_valid_after):
                return AuthzDecision(
                    effect=AuthzEffect.DENY,
                    reason_code=AuthzReasonCode.DENIED_TOKEN_REVOKED,
                )

        all_chain_org_ids = frozenset(n.org_unit_id for n in org_chain)
        inheritable_chain = resolve_inheritable_ancestors(org_chain)
        inheritable_org_ids = frozenset(n.org_unit_id for n in inheritable_chain)
        capability = self._catalog.get_capability(request.action)

        # Layer 1.3: M2M / Service Account pipeline (with full Explicit DENY evaluation)
        if principal.actor_type in (ActorType.MACHINE, ActorType.SERVICE_ACCOUNT):
            return await self._evaluate_m2m_pipeline(
                request=request,
                capability=capability,
                all_chain_org_ids=all_chain_org_ids,
                inheritable_chain=inheritable_chain,
                now_utc=now_utc,
            )

        # Layer 1.4: Principal directory health (MUST run before step-up MFA)
        snapshot = await self._load_principal_snapshot(
            principal.user_id, isolation_scope=request.isolation_scope
        )
        if snapshot is None:
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_UNAUTHENTICATED,
            )
        if snapshot.status is not UserStatus.ACTIVE:
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_ACCOUNT_SUSPENDED,
            )
        if _is_token_revoked(principal.token_issued_at, snapshot.tokens_valid_after):
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_TOKEN_REVOKED,
            )

        # Layer 1.5: Step-up MFA guard
        if capability is not None and capability.requires_mfa and not principal.mfa_verified:
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_STEP_UP_MFA_REQUIRED,
                obligations=(AuthzObligation.REQUIRE_MFA_STEP_UP,),
            )

        # Layer 2: Hierarchical ltree RBAC/PBAC
        effective_org_units = resolve_effective_org_unit_scopes(
            target_org_unit_id=request.target_org_unit_id,
            inheritable_chain=inheritable_chain,
            memberships=snapshot.memberships,
            now_utc=now_utc,
        )
        if not effective_org_units:
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER,
            )
        effective_role_ids = resolve_effective_role_ids(
            effective_org_units=effective_org_units,
            role_assignments=snapshot.role_assignments,
            now_utc=now_utc,
        )
        role_defs = await self._load_role_definitions(
            effective_role_ids, isolation_scope=request.isolation_scope
        )
        rbac_decision = self._evaluate_role_capabilities(role_defs, request.action)

        # Layer 3: Pure ABAC rules (chain-wide Explicit DENY) + non-sensitive ownership
        abac_decision = self._evaluate_abac_layered(
            request=request,
            all_chain_org_ids=all_chain_org_ids,
            inheritable_org_ids=inheritable_org_ids,
            effective_role_ids=effective_role_ids,
        )
        ownership_decision = evaluate_abac_ownership(request, capability=capability)

        # Layer 4: Indexed ReBAC grants (chain-wide Explicit DENY)
        rebac_decision = await self._evaluate_rebac_grants(
            request=request,
            all_chain_org_ids=all_chain_org_ids,
            inheritable_org_ids=inheritable_org_ids,
            effective_org_units=effective_org_units,
            effective_role_ids=effective_role_ids,
            now_utc=now_utc,
        )

        # Cross-layer reconciliation: Explicit DENY > Explicit ALLOW > Implicit DENY
        for layer_decision in (rbac_decision, abac_decision, rebac_decision):
            if layer_decision is not None and layer_decision.effect is AuthzEffect.DENY:
                return layer_decision
        sorted_roles = tuple(sorted(effective_role_ids))
        for layer_decision in (rbac_decision, abac_decision, ownership_decision, rebac_decision):
            if layer_decision is not None and layer_decision.effect is AuthzEffect.ALLOW:
                return AuthzDecision(
                    effect=layer_decision.effect,
                    reason_code=layer_decision.reason_code,
                    evaluated_in_us=layer_decision.evaluated_in_us,
                    matched_rule_id=layer_decision.matched_rule_id,
                    obligations=layer_decision.obligations,
                    effective_role_ids=sorted_roles,
                )

        return AuthzDecision(
            effect=AuthzEffect.DENY,
            reason_code=AuthzReasonCode.DENIED_MISSING_CAPABILITY,
        )

    async def evaluate(self, request: AuthzRequest) -> AuthzDecision:
        """Evaluate request through all 4 Local PDP layers with fail-closed 503 boundary."""
        started_ns = time.perf_counter_ns()
        try:
            raw_decision = await self._evaluate_pipeline(request)
        except (
            Exception
        ):  # Fail-closed security boundary: PDP/DB failures must return AUTHZ_UNAVAILABLE (503)
            elapsed_us = max(0, (time.perf_counter_ns() - started_ns) // 1000)
            logger.exception(
                "authz_pdp_unavailable",
                user_id=request.principal.user_id,
                actor_type=request.principal.actor_type.value,
                org_unit_id=request.target_org_unit_id,
                action=request.action,
                resource_type=request.resource.resource_type,
                evaluated_in_us=elapsed_us,
            )
            return AuthzDecision(
                effect=AuthzEffect.DENY,
                reason_code=AuthzReasonCode.DENIED_PDP_UNAVAILABLE,
                evaluated_in_us=elapsed_us,
            )
        elapsed_us = max(0, (time.perf_counter_ns() - started_ns) // 1000)
        decision = AuthzDecision(
            effect=raw_decision.effect,
            reason_code=raw_decision.reason_code,
            evaluated_in_us=elapsed_us,
            matched_rule_id=raw_decision.matched_rule_id,
            obligations=raw_decision.obligations,
            effective_role_ids=raw_decision.effective_role_ids,
        )
        if not decision.is_allowed:
            logger.error(
                "authz_denied",
                user_id=request.principal.user_id,
                actor_type=request.principal.actor_type.value,
                org_unit_id=request.target_org_unit_id,
                action=request.action,
                resource_type=request.resource.resource_type,
                reason_code=decision.reason_code.value,
                matched_rule_id=decision.matched_rule_id,
                evaluated_in_us=elapsed_us,
            )
        return decision
