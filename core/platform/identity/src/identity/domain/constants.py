"""Domain constants and enums for identity directory (IdP-agnostic)."""

from __future__ import annotations

from enum import StrEnum


class IdentityIdPrefix(StrEnum):
    """Canonical ID prefixes passed to ``seedwork.generate_id`` (no trailing underscore)."""

    USER = "usr"
    EXTERNAL_IDENTITY = "extid"
    EMAIL_DOMAIN_ROUTE = "edr"
    TRUSTED_ISSUER = "iss"


class UserAccountStatus(StrEnum):
    """Canonical Control Plane user directory lifecycle status."""

    ACTIVE = "active"
    SUSPENDED = "suspended"


class SsoProviderKind(StrEnum):
    """Supported enterprise SSO provider protocols."""

    CASDOOR = "casdoor"
    OIDC = "oidc"
    SAML = "saml"


DEFAULT_GLOBAL_ORGANIZATION = "integrena-global"

__all__ = [
    "DEFAULT_GLOBAL_ORGANIZATION",
    "IdentityIdPrefix",
    "SsoProviderKind",
    "UserAccountStatus",
]
