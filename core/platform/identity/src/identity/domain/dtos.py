"""Pure domain DTOs for identity IdP integration and Home Realm Discovery."""

from __future__ import annotations

from dataclasses import dataclass

from identity.domain.constants import SsoProviderKind


@dataclass(frozen=True)
class EnterpriseSsoConfig:
    """Outbound SSO configuration passed when provisioning a dedicated Enterprise IdP realm."""

    protocol: SsoProviderKind
    issuer_url: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    metadata_url: str | None = None

    def __post_init__(self) -> None:
        if self.issuer_url is not None:
            object.__setattr__(self, "issuer_url", self.issuer_url.strip().rstrip("/") or None)
        if self.client_id is not None:
            object.__setattr__(self, "client_id", self.client_id.strip() or None)
        if self.metadata_url is not None:
            object.__setattr__(self, "metadata_url", self.metadata_url.strip() or None)


@dataclass(frozen=True)
class ExternalIdentityRef:
    """Canonical reference returned by ``IdentityProviderAdminPort`` user calls."""

    idp_issuer: str
    idp_subject: str
    idp_realm_name: str
    created: bool = False


@dataclass(frozen=True)
class RealmRef:
    """Canonical reference returned when an isolated Enterprise realm is provisioned."""

    idp_issuer: str
    realm_name: str
    display_name: str


@dataclass(frozen=True)
class HomeRealmDecision:
    """Unauthenticated Home Realm Discovery output returned to login clients."""

    realm: str
    issuer: str
    client_id: str
    require_sso: bool
    sso_provider: str | None = None
    tenant_id: str | None = None
    login_hint: str | None = None


__all__ = [
    "EnterpriseSsoConfig",
    "ExternalIdentityRef",
    "HomeRealmDecision",
    "RealmRef",
]
