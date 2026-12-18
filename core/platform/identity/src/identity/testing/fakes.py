"""Mypy-checked in-memory repository & UoW fakes for Control Plane identity ports."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from identity.domain import (
    EmailDomainRoute,
    ExternalIdentityLink,
    TrustedIssuerConfig,
    UserIdentity,
)
from identity.ports import (
    EmailDomainRouteRepositoryPort,
    ExternalIdentityRepositoryPort,
    IdentityUnitOfWorkPort,
    IdentityUnitOfWorkScopePort,
    TrustedIssuerDirectoryPort,
    UserDirectoryRepositoryPort,
)
from seedwork import ConflictError, DomainError, DomainEvent, Result


class InMemoryUserDirectoryRepository(UserDirectoryRepositoryPort):
    """Typed in-memory user directory enforcing unique normalized email constraint."""

    def __init__(self) -> None:
        self.users_by_id: dict[str, UserIdentity] = {}
        self.outbox_events: list[DomainEvent] = []

    async def get_by_id(self, user_id: str) -> UserIdentity | None:
        return self.users_by_id.get(user_id.strip())

    async def find_by_email(self, email: str) -> UserIdentity | None:
        clean = email.strip().lower()
        return next((u for u in self.users_by_id.values() if u.email == clean), None)

    async def save(self, user: UserIdentity) -> Result[UserIdentity, DomainError]:
        for existing in self.users_by_id.values():
            if existing.email == user.email and existing.id != user.id:
                return Result.fail(
                    ConflictError(code="USER_EMAIL_CONFLICT", message="Email already exists.")
                )
        self.outbox_events.extend(user.pull_domain_events())
        self.users_by_id[user.id] = user
        return Result.ok(user)


class InMemoryExternalIdentityRepository(ExternalIdentityRepositoryPort):
    """Typed in-memory repository for ``(idp_issuer, idp_subject)`` links."""

    def __init__(self) -> None:
        self.links: list[ExternalIdentityLink] = []

    async def find_by_issuer_and_subject(
        self, *, idp_issuer: str, idp_subject: str
    ) -> ExternalIdentityLink | None:
        clean_iss = idp_issuer.strip().rstrip("/")
        clean_sub = idp_subject.strip()
        return next(
            (
                link
                for link in self.links
                if link.idp_issuer == clean_iss and link.idp_subject == clean_sub
            ),
            None,
        )

    async def list_for_user(self, user_id: str) -> tuple[ExternalIdentityLink, ...]:
        clean = user_id.strip()
        return tuple(link for link in self.links if link.user_id == clean)

    async def save_link(
        self, link: ExternalIdentityLink
    ) -> Result[ExternalIdentityLink, DomainError]:
        if await self.find_by_issuer_and_subject(
            idp_issuer=link.idp_issuer, idp_subject=link.idp_subject
        ):
            return Result.fail(
                ConflictError(
                    code="EXTERNAL_IDENTITY_CONFLICT",
                    message="External identity is already linked.",
                )
            )
        self.links.append(link)
        return Result.ok(link)


class InMemoryEmailDomainRouteRepository(EmailDomainRouteRepositoryPort):
    """Typed in-memory repository for verified DNS domain routes."""

    def __init__(self) -> None:
        self.routes_by_domain: dict[str, EmailDomainRoute] = {}

    async def find_by_domain(self, domain: str) -> EmailDomainRoute | None:
        return self.routes_by_domain.get(domain.strip().lower())

    async def save(self, route: EmailDomainRoute) -> Result[EmailDomainRoute, DomainError]:
        existing = self.routes_by_domain.get(route.domain)
        if existing is not None and existing.id != route.id:
            return Result.fail(
                ConflictError(code="EMAIL_DOMAIN_CONFLICT", message="Domain already registered.")
            )
        self.routes_by_domain[route.domain] = route
        return Result.ok(route)


class InMemoryTrustedIssuerDirectory(TrustedIssuerDirectoryPort):
    """Typed in-memory directory for trusted OIDC issuers."""

    def __init__(self) -> None:
        self.issuers_by_url: dict[str, TrustedIssuerConfig] = {}

    async def find_active_by_issuer_url(self, issuer_url: str) -> TrustedIssuerConfig | None:
        cfg = self.issuers_by_url.get(issuer_url.strip().rstrip("/"))
        if cfg is None or not cfg.is_active:
            return None
        return cfg

    async def list_active(self) -> tuple[TrustedIssuerConfig, ...]:
        return tuple(
            sorted(
                (cfg for cfg in self.issuers_by_url.values() if cfg.is_active),
                key=lambda c: c.issuer_url,
            )
        )

    async def save(self, issuer: TrustedIssuerConfig) -> Result[TrustedIssuerConfig, DomainError]:
        self.issuers_by_url[issuer.issuer_url] = issuer
        return Result.ok(issuer)


class _InMemoryIdentityUowScope(IdentityUnitOfWorkScopePort):
    def __init__(
        self,
        *,
        users: InMemoryUserDirectoryRepository,
        external_identities: InMemoryExternalIdentityRepository,
    ) -> None:
        self._users = users
        self._ext = external_identities
        self._committed = False

    @property
    def users(self) -> UserDirectoryRepositoryPort:
        return self._users

    @property
    def external_identities(self) -> ExternalIdentityRepositoryPort:
        return self._ext

    async def commit(self) -> None:
        self._committed = True

    @property
    def committed(self) -> bool:
        return self._committed


class InMemoryIdentityUnitOfWork(IdentityUnitOfWorkPort):
    """Typed atomic in-memory UoW with rollback snapshot semantics on uncommitted exit."""

    def __init__(
        self,
        *,
        users: InMemoryUserDirectoryRepository,
        external_identities: InMemoryExternalIdentityRepository,
    ) -> None:
        self._users = users
        self._ext = external_identities

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[IdentityUnitOfWorkScopePort]:
        users_snapshot = dict(self._users.users_by_id)
        outbox_snapshot = list(self._users.outbox_events)
        links_snapshot = list(self._ext.links)
        scope = _InMemoryIdentityUowScope(users=self._users, external_identities=self._ext)
        try:
            yield scope
        except BaseException:
            self._users.users_by_id = users_snapshot
            self._users.outbox_events = outbox_snapshot
            self._ext.links = links_snapshot
            raise
        if not scope.committed:
            self._users.users_by_id = users_snapshot
            self._users.outbox_events = outbox_snapshot
            self._ext.links = links_snapshot


__all__ = [
    "InMemoryEmailDomainRouteRepository",
    "InMemoryExternalIdentityRepository",
    "InMemoryIdentityUnitOfWork",
    "InMemoryTrustedIssuerDirectory",
    "InMemoryUserDirectoryRepository",
]
