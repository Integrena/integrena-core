"""Immutable domain DTOs for Single-Tenant Cell 4-Layer Local PDP authorization."""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass, field
from datetime import datetime

from authz.domain.enums import (
    ActorType,
    AuthzEffect,
    AuthzObligation,
    AuthzReasonCode,
    GrantSubjectType,
    MembershipScope,
    OrgUnitLevel,
    PolicyEngineType,
    UserStatus,
)


@dataclass(frozen=True)
class TokenClaims:
    """Verified OIDC RFC 7519 token claims returned by TokenVerifierPort."""

    subject: str
    issuer: str
    audiences: tuple[str, ...]
    expires_at: datetime
    issued_at: datetime
    jti: str | None = None
    email: str | None = None
    email_verified: bool = False
    display_name: str | None = None
    actor_type: ActorType = ActorType.HUMAN
    mfa_verified: bool = False
    token_scopes: tuple[str, ...] = ()
    roles: tuple[str, ...] = ()
    bound_org_unit_id: str | None = None
    azp: str | None = None
    tenant_id: str | None = None


@dataclass(frozen=True)
class TrustedIssuerDTO:
    """Configured OIDC Identity Provider issuer (Entra ID, Okta, Keycloak)."""

    issuer_url: str
    allowed_audiences: tuple[str, ...]
    jwks_uri: str | None = None
    allowed_azp: tuple[str, ...] = ()
    is_active: bool = True
    host_header_override: str | None = None

    def __post_init__(self) -> None:
        if not self.issuer_url or not self.issuer_url.strip():
            raise ValueError("issuer_url must be non-empty")
        clean_audiences = tuple(a.strip() for a in self.allowed_audiences if a and a.strip())
        if not clean_audiences:
            raise ValueError("allowed_audiences must contain at least one non-empty audience")
        object.__setattr__(self, "allowed_audiences", clean_audiences)
        if self.jwks_uri is not None:
            clean_jwks = self.jwks_uri.strip()
            object.__setattr__(self, "jwks_uri", clean_jwks if clean_jwks else None)
        if self.allowed_azp:
            clean_azp = tuple(a.strip() for a in self.allowed_azp if a and a.strip())
            object.__setattr__(self, "allowed_azp", clean_azp)
        if self.host_header_override is not None:
            override = self.host_header_override
            if not override or any(ord(ch) <= 32 or ord(ch) == 127 for ch in override):
                raise ValueError(
                    "host_header_override must not be empty or contain control/whitespace characters"
                )


@dataclass(frozen=True)
class OrgUnitNodeDTO:
    """Node in the cell's single-tenant ltree org hierarchy (OpCo -> Region -> Division)."""

    org_unit_id: str
    name: str
    level: OrgUnitLevel
    hierarchy_path: str
    status: str = "active"
    block_parent_inheritance: bool = False
    tokens_valid_after: datetime | None = None


@dataclass(frozen=True)
class MembershipDTO:
    """Principal membership binding to an org unit with DIRECT or SUBTREE scope."""

    org_unit_id: str
    scope: MembershipScope = MembershipScope.SUBTREE
    status: str = "active"
    expires_at: datetime | None = None


@dataclass(frozen=True)
class RoleAssignmentDTO:
    """Scoped assignment of a role to a principal within an org unit."""

    org_unit_id: str
    role_id: str
    expires_at: datetime | None = None


@dataclass(frozen=True)
class RoleDefinitionDTO:
    """Role capability grant and explicit deny sets (AWS IAM deny-overrides-allow)."""

    role_id: str
    name: str
    capabilities: frozenset[str] = field(default_factory=frozenset)
    deny_capabilities: frozenset[str] = field(default_factory=frozenset)
    is_system: bool = False


@dataclass(frozen=True)
class PrincipalSnapshotDTO:
    """Cached directory snapshot for a principal (human or service account)."""

    user_id: str
    status: UserStatus = UserStatus.ACTIVE
    email: str | None = None
    tokens_valid_after: datetime | None = None
    memberships: tuple[MembershipDTO, ...] = ()
    role_assignments: tuple[RoleAssignmentDTO, ...] = ()


@dataclass(frozen=True)
class PolicyRuleDTO:
    """Layer 3 pure ABAC policy rule evaluated by priority (Explicit DENY wins)."""

    rule_id: str
    org_unit_id: str
    engine: PolicyEngineType
    effect: AuthzEffect
    resource_type_pattern: str
    action_pattern: str
    subject_patterns: tuple[str, ...] = ("*",)
    priority: int = 100
    is_active: bool = True
    require_mfa: bool = False
    classification: str | None = None
    match_cidrs: tuple[str, ...] = ()
    excluded_cidrs: tuple[str, ...] = ()
    resource_attributes: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        for field_name, cidrs in (
            ("match_cidrs", self.match_cidrs),
            ("excluded_cidrs", self.excluded_cidrs),
        ):
            for cidr in cidrs:
                try:
                    ipaddress.ip_network(cidr.strip(), strict=False)
                except ValueError as exc:
                    raise ValueError(f"Invalid CIDR '{cidr}' in {field_name}") from exc


@dataclass(frozen=True)
class ResourceGrantDTO:
    """Layer 4 indexed ReBAC resource-level grant (per-batch, per-connection, per-resource)."""

    grant_id: str
    org_unit_id: str
    subject_type: GrantSubjectType
    subject_id: str
    resource_type: str
    resource_id: str
    relation: str
    effect: AuthzEffect = AuthzEffect.ALLOW
    allowed_actions: tuple[str, ...] = ()
    expires_at: datetime | None = None


@dataclass(frozen=True)
class PrincipalContext:
    """Runtime authenticated principal context passed into the Local PDP."""

    user_id: str
    actor_type: ActorType = ActorType.HUMAN
    email: str | None = None
    jti: str | None = None
    token_issued_at: datetime | None = None
    mfa_verified: bool = False
    client_ip: str | None = None
    token_scopes: tuple[str, ...] = ()
    bound_org_unit_id: str | None = None


@dataclass(frozen=True)
class ResourceContext:
    """Target resource metadata evaluated by Layers 2-4."""

    resource_type: str
    resource_id: str | None = None
    owner_user_id: str | None = None
    classification: str | None = None
    attributes: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class AuthzRequest:
    """Authorization evaluation request passed to HybridLocalAuthorizationEngine."""

    principal: PrincipalContext
    target_org_unit_id: str
    action: str
    resource: ResourceContext
    isolation_scope: str = "default"
    required_root_org_unit_id: str | None = None

    def __post_init__(self) -> None:
        clean_scope = self.isolation_scope.strip()
        if not clean_scope:
            raise ValueError("isolation_scope must be non-empty")
        object.__setattr__(self, "isolation_scope", clean_scope)
        if self.required_root_org_unit_id is not None:
            clean_root = self.required_root_org_unit_id.strip()
            if not clean_root:
                raise ValueError("required_root_org_unit_id must be non-empty when provided")
            object.__setattr__(self, "required_root_org_unit_id", clean_root)


@dataclass(frozen=True)
class AuthzDecision:
    """Auditable authorization decision produced by the 4-Layer Local PDP."""

    effect: AuthzEffect
    reason_code: AuthzReasonCode
    evaluated_in_us: int = 0
    matched_rule_id: str | None = None
    obligations: tuple[AuthzObligation, ...] = ()
    effective_role_ids: tuple[str, ...] = ()

    @property
    def is_allowed(self) -> bool:
        return self.effect is AuthzEffect.ALLOW
