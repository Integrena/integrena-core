"""In-memory Local PDP catalog, directory, and ReBAC grant adapters for startup/cell wiring."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from authz.domain import (
    BUILTIN_PLATFORM_ROLES,
    PLATFORM_CAPABILITY_CATALOG,
    CapabilityDescriptor,
    GrantSubjectType,
    OrgUnitNodeDTO,
    PolicyRuleDTO,
    PrincipalSnapshotDTO,
    ResourceGrantDTO,
    RoleDefinitionDTO,
    TrustedIssuerDTO,
    parse_ancestor_ids,
)


class InMemoryGlobalAuthzCatalog:
    """Low-cardinality RAM catalog implementing GlobalAuthzCatalogPort."""

    def __init__(
        self,
        *,
        trusted_issuers: Sequence[TrustedIssuerDTO] = (),
        capabilities: Mapping[str, CapabilityDescriptor] | None = None,
        system_roles: Mapping[str, RoleDefinitionDTO] | None = None,
        policy_rules: Sequence[PolicyRuleDTO] = (),
    ) -> None:
        # Exact RFC 8414 / OIDC Core `iss` match (no silent trailing-slash stripping).
        self._issuers: dict[str, TrustedIssuerDTO] = {
            item.issuer_url.strip(): item for item in trusted_issuers
        }
        self._capabilities: dict[str, CapabilityDescriptor] = dict(
            PLATFORM_CAPABILITY_CATALOG if capabilities is None else capabilities
        )
        self._system_roles: dict[str, RoleDefinitionDTO] = dict(
            BUILTIN_PLATFORM_ROLES if system_roles is None else system_roles
        )
        self._rules_by_org: dict[str, list[PolicyRuleDTO]] = {}
        for rule in policy_rules:
            self._rules_by_org.setdefault(rule.org_unit_id, []).append(rule)

    def get_trusted_issuer(self, issuer_url: str) -> TrustedIssuerDTO | None:
        return self._issuers.get(issuer_url.strip())

    def get_capability(self, capability_code: str) -> CapabilityDescriptor | None:
        return self._capabilities.get(capability_code)

    def get_system_role(self, role_id: str) -> RoleDefinitionDTO | None:
        return self._system_roles.get(role_id)

    def get_policy_rules(self, org_unit_ids: frozenset[str]) -> tuple[PolicyRuleDTO, ...]:
        matched: list[PolicyRuleDTO] = []
        for org_id in sorted(org_unit_ids):
            matched.extend(self._rules_by_org.get(org_id, ()))
        return tuple(matched)


class InMemoryAuthzDirectory:
    """In-memory directory adapter implementing AuthzDirectoryPort for single-tenant cells."""

    def __init__(
        self,
        *,
        principals: Sequence[PrincipalSnapshotDTO] = (),
        org_units: Sequence[OrgUnitNodeDTO] = (),
        roles: Sequence[RoleDefinitionDTO] = (),
    ) -> None:
        self._principals: dict[str, PrincipalSnapshotDTO] = {p.user_id: p for p in principals}
        self._org_units: dict[str, OrgUnitNodeDTO] = {o.org_unit_id: o for o in org_units}
        self._roles: dict[str, RoleDefinitionDTO] = {r.role_id: r for r in roles}

    def upsert_principal(self, snapshot: PrincipalSnapshotDTO) -> None:
        self._principals[snapshot.user_id] = snapshot

    async def get_principal_snapshot(self, user_id: str) -> PrincipalSnapshotDTO | None:
        return self._principals.get(user_id)

    async def get_org_unit_ancestor_chain(self, org_unit_id: str) -> tuple[OrgUnitNodeDTO, ...]:
        leaf = self._org_units.get(org_unit_id)
        if leaf is None:
            return ()
        ancestors = parse_ancestor_ids(leaf.hierarchy_path)
        if not ancestors or ancestors[-1] != org_unit_id:
            return ()
        chain: list[OrgUnitNodeDTO] = []
        for anc_id in ancestors:
            node = self._org_units.get(anc_id)
            if node is None:
                return ()
            chain.append(node)
        return tuple(chain)

    async def get_roles_by_ids(self, role_ids: Sequence[str]) -> dict[str, RoleDefinitionDTO]:
        return {rid: self._roles[rid] for rid in role_ids if rid in self._roles}


class InMemoryResourceGrantRepository:
    """In-memory Layer 4 ReBAC grant repository implementing ResourceGrantRepositoryPort."""

    def __init__(self, grants: Sequence[ResourceGrantDTO] = ()) -> None:
        self._grants = list(grants)

    async def find_matching_grants(
        self,
        *,
        org_unit_ids: frozenset[str],
        resource_type: str,
        resource_id: str,
        user_id: str,
        role_ids: frozenset[str],
    ) -> tuple[ResourceGrantDTO, ...]:
        matched: list[ResourceGrantDTO] = []
        for grant in self._grants:
            if grant.org_unit_id not in org_unit_ids:
                continue
            if grant.resource_type != resource_type or grant.resource_id != resource_id:
                continue
            subject_hit = (
                (grant.subject_type is GrantSubjectType.USER and grant.subject_id == user_id)
                or (
                    grant.subject_type is GrantSubjectType.ORG_UNIT
                    and grant.subject_id in org_unit_ids
                )
                or (grant.subject_type is GrantSubjectType.ROLE and grant.subject_id in role_ids)
            )
            if subject_hit:
                matched.append(grant)
        return tuple(matched)
