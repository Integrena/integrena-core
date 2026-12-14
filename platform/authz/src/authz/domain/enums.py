"""Pure domain enums for Single-Tenant Utility 4-Layer Local PDP authorization."""

from __future__ import annotations

from enum import StrEnum


class ActorType(StrEnum):
    """Caller identity category evaluated by the Local PDP."""

    HUMAN = "HUMAN"
    MACHINE = "MACHINE"
    SERVICE_ACCOUNT = "SERVICE_ACCOUNT"


class OrgUnitLevel(StrEnum):
    """Hierarchical utility organizational unit depth (ltree-backed)."""

    OPERATING_COMPANY = "OPERATING_COMPANY"
    REGION = "REGION"
    DIVISION = "DIVISION"
    SUB_DIVISION = "SUB_DIVISION"


class MembershipScope(StrEnum):
    """Whether an org-unit membership applies only to the node or inherits down its subtree."""

    DIRECT = "DIRECT"
    SUBTREE = "SUBTREE"


class UserStatus(StrEnum):
    """Operational lifecycle status of an authenticated utility principal."""

    ACTIVE = "ACTIVE"
    SUSPENDED = "SUSPENDED"
    DISABLED = "DISABLED"


class AuthzEffect(StrEnum):
    """Policy rule / grant evaluation effect (Explicit DENY always overrides ALLOW)."""

    ALLOW = "ALLOW"
    DENY = "DENY"


class PolicyEngineType(StrEnum):
    """Supported Layer 3 policy rule evaluation engines."""

    ABAC = "ABAC"


class GrantSubjectType(StrEnum):
    """Subject granularity for Layer 4 indexed ReBAC resource grants."""

    USER = "USER"
    ORG_UNIT = "ORG_UNIT"
    ROLE = "ROLE"


class AuthzObligation(StrEnum):
    """Actionable obligations returned alongside an authorization decision."""

    REQUIRE_MFA_STEP_UP = "REQUIRE_MFA_STEP_UP"


class AuthzReasonCode(StrEnum):
    """Structured fail-closed decision reason codes emitted by the Local PDP."""

    ALLOWED_BY_RBAC = "ALLOWED_BY_RBAC"
    ALLOWED_BY_M2M_SCOPE = "ALLOWED_BY_M2M_SCOPE"
    ALLOWED_BY_ABAC_POLICY = "ALLOWED_BY_ABAC_POLICY"
    ALLOWED_BY_ABAC_OWNERSHIP = "ALLOWED_BY_ABAC_OWNERSHIP"
    ALLOWED_BY_REBAC_GRANT = "ALLOWED_BY_REBAC_GRANT"
    DENIED_UNAUTHENTICATED = "DENIED_UNAUTHENTICATED"
    DENIED_UNTRUSTED_ISSUER = "DENIED_UNTRUSTED_ISSUER"
    DENIED_TOKEN_REVOKED = "DENIED_TOKEN_REVOKED"
    DENIED_ACCOUNT_SUSPENDED = "DENIED_ACCOUNT_SUSPENDED"
    DENIED_ORG_UNIT_NOT_FOUND = "DENIED_ORG_UNIT_NOT_FOUND"
    DENIED_ORG_UNIT_SUSPENDED = "DENIED_ORG_UNIT_SUSPENDED"
    DENIED_NOT_ORG_UNIT_MEMBER = "DENIED_NOT_ORG_UNIT_MEMBER"
    DENIED_M2M_ORG_MISMATCH = "DENIED_M2M_ORG_MISMATCH"
    DENIED_M2M_CAPABILITY_FORBIDDEN = "DENIED_M2M_CAPABILITY_FORBIDDEN"
    DENIED_M2M_SCOPE_MISSING = "DENIED_M2M_SCOPE_MISSING"
    DENIED_STEP_UP_MFA_REQUIRED = "DENIED_STEP_UP_MFA_REQUIRED"
    DENIED_EXPLICIT_POLICY = "DENIED_EXPLICIT_POLICY"
    DENIED_EXPLICIT_REBAC_GRANT = "DENIED_EXPLICIT_REBAC_GRANT"
    DENIED_MISSING_CAPABILITY = "DENIED_MISSING_CAPABILITY"
    DENIED_PDP_UNAVAILABLE = "AUTHZ_UNAVAILABLE"


class UtilityCapability(StrEnum):
    """Energy Operations Cockpit role & fine-grained capabilities."""

    OPS_VIEWER = "ops:viewer"
    OPS_OPERATOR = "ops:operator"
    OPS_REPLAY_ADMIN = "ops:replay_admin"
    SECURITY_AUDITOR = "security:auditor"
    PII_VIEWER = "pii:viewer"


class StandardUtilityRole(StrEnum):
    """Built-in utility operational roles mapped to standard capabilities."""

    OPS_VIEWER = "role_ops_viewer"
    OPS_OPERATOR = "role_ops_operator"
    OPS_REPLAY_ADMIN = "role_ops_replay_admin"
    SECURITY_AUDITOR = "role_security_auditor"
    PII_VIEWER = "role_pii_viewer"
