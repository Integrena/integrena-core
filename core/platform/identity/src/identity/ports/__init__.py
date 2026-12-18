"""Hexagonal outbound ports for identity management and Home Realm Discovery."""

from identity.ports.home_realm_port import FallbackHomeRealmResolverPort, HomeRealmResolverPort
from identity.ports.idp_admin_port import IdentityProviderAdminPort
from identity.ports.repositories import (
    EmailDomainRouteRepositoryPort,
    ExternalIdentityRepositoryPort,
    IdentityUnitOfWorkPort,
    IdentityUnitOfWorkScopePort,
    TrustedIssuerDirectoryPort,
    UserDirectoryRepositoryPort,
)

__all__ = [
    "EmailDomainRouteRepositoryPort",
    "ExternalIdentityRepositoryPort",
    "FallbackHomeRealmResolverPort",
    "HomeRealmResolverPort",
    "IdentityProviderAdminPort",
    "IdentityUnitOfWorkPort",
    "IdentityUnitOfWorkScopePort",
    "TrustedIssuerDirectoryPort",
    "UserDirectoryRepositoryPort",
]
