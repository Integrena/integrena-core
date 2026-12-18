"""Hexagonal Outbound Port for Identity Provider Management APIs (Casdoor / OIDC IdPs)."""

from __future__ import annotations

from typing import Protocol

from identity.domain import EnterpriseSsoConfig, ExternalIdentityRef, RealmRef
from seedwork import DomainError, Result


class IdentityProviderAdminPort(Protocol):
    """Minimal 5-method outbound admin contract decoupling IdP implementations."""

    async def create_user(
        self,
        *,
        realm: str,
        email: str,
        display_name: str,
        initial_password: str | None = None,
    ) -> Result[ExternalIdentityRef, DomainError]: ...

    async def update_user(
        self,
        *,
        realm: str,
        external_subject: str,
        email: str | None = None,
        display_name: str | None = None,
    ) -> Result[None, DomainError]: ...

    async def set_user_active(
        self,
        *,
        realm: str,
        external_subject: str,
        active: bool,
    ) -> Result[None, DomainError]: ...

    async def delete_user(
        self,
        *,
        realm: str,
        external_subject: str,
    ) -> Result[None, DomainError]: ...

    async def provision_dedicated_enterprise_realm(
        self,
        *,
        slug: str,
        display_name: str,
        sso_config: EnterpriseSsoConfig | None = None,
    ) -> Result[RealmRef, DomainError]: ...


__all__ = ["IdentityProviderAdminPort"]
