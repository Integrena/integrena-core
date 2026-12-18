"""Typed in-memory testing doubles for Control Plane identity ports."""

from identity.testing.fakes import (
    InMemoryEmailDomainRouteRepository,
    InMemoryExternalIdentityRepository,
    InMemoryIdentityUnitOfWork,
    InMemoryTrustedIssuerDirectory,
    InMemoryUserDirectoryRepository,
)
from identity.testing.idp_fake import FakeIdentityProviderAdmin, FakeIdentityProviderUser

__all__ = [
    "FakeIdentityProviderAdmin",
    "FakeIdentityProviderUser",
    "InMemoryEmailDomainRouteRepository",
    "InMemoryExternalIdentityRepository",
    "InMemoryIdentityUnitOfWork",
    "InMemoryTrustedIssuerDirectory",
    "InMemoryUserDirectoryRepository",
]
