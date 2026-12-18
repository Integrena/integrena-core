"""Composable Home Realm Discovery (HRD) routing strategies."""

from __future__ import annotations

from collections.abc import Callable

from identity.domain import DEFAULT_GLOBAL_ORGANIZATION, HomeRealmDecision
from identity.ports import EmailDomainRouteRepositoryPort


class EnterpriseHomeRealmResolver:
    """Resolves DNS-verified enterprise email domains to dedicated realms/SSO issuers."""

    def __init__(
        self,
        *,
        domain_routes: EmailDomainRouteRepositoryPort,
        default_issuer: str,
        client_id_for_realm: Callable[[str], str],
    ) -> None:
        self._domain_routes = domain_routes
        self._default_issuer = default_issuer.strip().rstrip("/")
        self._client_id_for_realm = client_id_for_realm

    @property
    def name(self) -> str:
        return "enterprise"

    async def resolve(self, *, email: str, domain: str) -> HomeRealmDecision | None:
        if not domain:
            return None
        route = await self._domain_routes.find_by_domain(domain)
        if route is None or not route.is_verified:
            return None
        return HomeRealmDecision(
            realm=route.idp_realm_name,
            issuer=route.idp_issuer or self._default_issuer,
            client_id=self._client_id_for_realm(route.idp_realm_name),
            require_sso=route.sso_enforced,
            sso_provider=None,
            tenant_id=route.tenant_id,
            login_hint=email or None,
        )


class PlatformHomeRealmResolver:
    """Resolves operator corporate email domains to the isolated platform realm/client."""

    def __init__(
        self,
        *,
        platform_domains: frozenset[str],
        platform_realm: str,
        issuer: str,
        client_id: str,
    ) -> None:
        self._platform_domains = frozenset(d.strip().lower() for d in platform_domains if d.strip())
        self._platform_realm = platform_realm.strip()
        self._issuer = issuer.strip().rstrip("/")
        self._client_id = client_id.strip()

    @property
    def name(self) -> str:
        return "platform"

    async def resolve(self, *, email: str, domain: str) -> HomeRealmDecision | None:
        if not domain or not self._client_id or domain not in self._platform_domains:
            return None
        return HomeRealmDecision(
            realm=self._platform_realm,
            issuer=self._issuer,
            client_id=self._client_id,
            require_sso=False,
            sso_provider=None,
            tenant_id=None,
            login_hint=email or None,
        )


class GlobalHomeRealmResolver:
    """Unconditional fallback routing unknown/unverified domains to the shared global realm."""

    def __init__(
        self,
        *,
        issuer: str,
        client_id: str,
        global_realm: str = DEFAULT_GLOBAL_ORGANIZATION,
    ) -> None:
        self._global_realm = global_realm.strip() or DEFAULT_GLOBAL_ORGANIZATION
        self._issuer = issuer.strip().rstrip("/")
        self._client_id = client_id.strip()

    @property
    def name(self) -> str:
        return "global"

    def resolve(self, *, email: str, domain: str) -> HomeRealmDecision:
        del domain
        return HomeRealmDecision(
            realm=self._global_realm,
            issuer=self._issuer,
            client_id=self._client_id,
            require_sso=False,
            sso_provider=None,
            tenant_id=None,
            login_hint=email or None,
        )


__all__ = [
    "EnterpriseHomeRealmResolver",
    "GlobalHomeRealmResolver",
    "PlatformHomeRealmResolver",
]
