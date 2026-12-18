"""Hexagonal Outbound Persistence Ports for Control Plane identity tables."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from typing import Protocol

from identity.domain import (
    EmailDomainRoute,
    ExternalIdentityLink,
    TrustedIssuerConfig,
    UserIdentity,
)
from seedwork import DomainError, Result


class UserDirectoryRepositoryPort(Protocol):
    """Persistence contract for canonical Control Plane users."""

    async def get_by_id(self, user_id: str) -> UserIdentity | None: ...

    async def find_by_email(self, email: str) -> UserIdentity | None: ...

    async def save(self, user: UserIdentity) -> Result[UserIdentity, DomainError]: ...


class ExternalIdentityRepositoryPort(Protocol):
    """Persistence contract for external ``(idp_issuer, idp_subject)`` links."""

    async def find_by_issuer_and_subject(
        self, *, idp_issuer: str, idp_subject: str
    ) -> ExternalIdentityLink | None: ...

    async def list_for_user(self, user_id: str) -> tuple[ExternalIdentityLink, ...]: ...

    async def save_link(
        self, link: ExternalIdentityLink
    ) -> Result[ExternalIdentityLink, DomainError]: ...


class EmailDomainRouteRepositoryPort(Protocol):
    """Persistence contract for DNS-verified enterprise email domain routes."""

    async def find_by_domain(self, domain: str) -> EmailDomainRoute | None: ...

    async def save(self, route: EmailDomainRoute) -> Result[EmailDomainRoute, DomainError]: ...


class TrustedIssuerDirectoryPort(Protocol):
    """Directory contract for active trusted OIDC token issuers."""

    async def find_active_by_issuer_url(self, issuer_url: str) -> TrustedIssuerConfig | None: ...

    async def list_active(self) -> tuple[TrustedIssuerConfig, ...]: ...

    async def save(
        self, issuer: TrustedIssuerConfig
    ) -> Result[TrustedIssuerConfig, DomainError]: ...


class IdentityUnitOfWorkScopePort(Protocol):
    """Single ACID database transaction exposing identity repositories atomically."""

    @property
    def users(self) -> UserDirectoryRepositoryPort: ...

    @property
    def external_identities(self) -> ExternalIdentityRepositoryPort: ...

    async def commit(self) -> None: ...


class IdentityUnitOfWorkPort(Protocol):
    """Factory opening atomic multi-table identity transactions."""

    def begin(self) -> AbstractAsyncContextManager[IdentityUnitOfWorkScopePort]: ...


__all__ = [
    "EmailDomainRouteRepositoryPort",
    "ExternalIdentityRepositoryPort",
    "IdentityUnitOfWorkPort",
    "IdentityUnitOfWorkScopePort",
    "TrustedIssuerDirectoryPort",
    "UserDirectoryRepositoryPort",
]
