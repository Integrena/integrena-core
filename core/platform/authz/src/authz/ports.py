"""Hexagonal Ports (Protocols) for Single-Tenant Cell 4-Layer Local PDP."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from authz.domain import (
    AuthzDecision,
    AuthzRequest,
    CapabilityDescriptor,
    OrgUnitNodeDTO,
    PolicyRuleDTO,
    PrincipalSnapshotDTO,
    ResourceGrantDTO,
    RoleDefinitionDTO,
    TokenClaims,
    TrustedIssuerDTO,
)
from seedwork import DomainError, Result


class TokenVerifierPort(Protocol):
    """RFC 7519 OIDC JWT verifier (Entra ID / Okta / Keycloak)."""

    async def verify(self, token: str) -> Result[TokenClaims, DomainError]: ...


class GlobalAuthzCatalogPort(Protocol):
    """Low-cardinality RAM catalog of trusted issuers, capabilities, system roles & ABAC rules."""

    def get_trusted_issuer(self, issuer_url: str) -> TrustedIssuerDTO | None: ...

    def get_capability(self, capability_code: str) -> CapabilityDescriptor | None: ...

    def get_system_role(self, role_id: str) -> RoleDefinitionDTO | None: ...

    def get_policy_rules(self, org_unit_ids: frozenset[str]) -> tuple[PolicyRuleDTO, ...]: ...


class PrincipalCachePort(Protocol):
    """Bounded L1 LRU+TTL cache for high-cardinality principals, org units, roles & revoked JTIs."""

    def get_principal(
        self, user_id: str, *, isolation_scope: str = "default"
    ) -> PrincipalSnapshotDTO | None: ...

    def set_principal(
        self,
        user_id: str,
        snapshot: PrincipalSnapshotDTO,
        *,
        isolation_scope: str = "default",
    ) -> None: ...

    def invalidate_principal(self, user_id: str, *, isolation_scope: str = "default") -> None: ...

    def get_org_unit_chain(
        self, org_unit_id: str, *, isolation_scope: str = "default"
    ) -> tuple[OrgUnitNodeDTO, ...] | None: ...

    def set_org_unit_chain(
        self,
        org_unit_id: str,
        chain: tuple[OrgUnitNodeDTO, ...],
        *,
        isolation_scope: str = "default",
    ) -> None: ...

    def invalidate_org_unit_chain(
        self, org_unit_id: str, *, isolation_scope: str = "default"
    ) -> None: ...

    def get_role(
        self, role_id: str, *, isolation_scope: str = "default"
    ) -> RoleDefinitionDTO | None: ...

    def set_role(
        self,
        role_id: str,
        role: RoleDefinitionDTO,
        *,
        isolation_scope: str = "default",
    ) -> None: ...

    def invalidate_role(self, role_id: str, *, isolation_scope: str = "default") -> None: ...

    def is_jti_revoked(self, jti: str, *, isolation_scope: str = "default") -> bool: ...

    def revoke_jti(
        self,
        jti: str,
        *,
        ttl_seconds: float | None = None,
        isolation_scope: str = "default",
    ) -> None: ...

    def clear_scope(self, isolation_scope: str) -> None: ...

    def clear(self) -> None: ...


class AuthzDirectoryPort(Protocol):
    """Authoritative directory port resolving principals, ltree org chains, and custom roles."""

    async def get_principal_snapshot(self, user_id: str) -> PrincipalSnapshotDTO | None: ...

    async def get_org_unit_ancestor_chain(self, org_unit_id: str) -> tuple[OrgUnitNodeDTO, ...]: ...

    async def get_roles_by_ids(self, role_ids: Sequence[str]) -> dict[str, RoleDefinitionDTO]: ...


class ResourceGrantRepositoryPort(Protocol):
    """Layer 4 indexed ReBAC resource grant lookup port."""

    async def find_matching_grants(
        self,
        *,
        org_unit_ids: frozenset[str],
        resource_type: str,
        resource_id: str,
        user_id: str,
        role_ids: frozenset[str],
    ) -> tuple[ResourceGrantDTO, ...]: ...


class AuthorizationEnginePort(Protocol):
    """Primary inbound port for evaluating authorization decisions via the 4-Layer Local PDP."""

    async def evaluate(self, request: AuthzRequest) -> AuthzDecision: ...


@dataclass(frozen=True)
class ResolvedTenantRequestScope:
    """Verified multi-tenant authorization scope extracted from signed OIDC claims."""

    tenant_id: str
    app_slug: str
    isolation_scope: str
    required_root_org_unit_id: str
    org_unit_id: str | None = None


class TenantRequestScopeResolverPort(Protocol):
    """Port resolving fail-closed tenant isolation scope after JWT signature verification."""

    def resolve_from_claims(
        self,
        *,
        claims: TokenClaims,
        requested_org_unit_id: str | None,
        requested_tenant_id: str | None,
    ) -> Result[ResolvedTenantRequestScope, DomainError]: ...
