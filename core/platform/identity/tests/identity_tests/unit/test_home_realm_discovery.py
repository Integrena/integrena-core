"""Unit tests for Home Realm Discovery (HRD) routing strategies."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from identity.application import (
    EnterpriseHomeRealmResolver,
    GlobalHomeRealmResolver,
    PlatformHomeRealmResolver,
    ResolveHomeRealmCommand,
    ResolveHomeRealmUseCase,
)
from identity.domain import DEFAULT_GLOBAL_ORGANIZATION, EmailDomainRoute
from identity.testing import InMemoryEmailDomainRouteRepository

_NOW = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)


@pytest.mark.unit
async def test_home_realm_discovery_routes_verified_enterprise_fallback() -> None:
    routes = InMemoryEmailDomainRouteRepository()
    await routes.save(
        EmailDomainRoute.create(
            domain="verified-ent.com",
            tenant_id="tnt_ent",
            idp_issuer="https://sso.verified-ent.com",
            idp_realm_name="org_ent",
            sso_enforced=True,
            verified_at_utc=_NOW,
            now_utc=_NOW,
        ).unwrap()
    )
    await routes.save(
        EmailDomainRoute.create(
            domain="unverified-ent.com",
            tenant_id="tnt_u",
            idp_issuer="https://sso.unverified.com",
            idp_realm_name="org_unverified",
            sso_enforced=True,
            verified_at_utc=None,
            now_utc=_NOW,
        ).unwrap()
    )

    hrd = ResolveHomeRealmUseCase(
        resolvers=(
            EnterpriseHomeRealmResolver(
                domain_routes=routes,
                default_issuer="https://idp.integrena.com",
                client_id_for_realm=lambda r: f"cli_{r}",
            ),
            PlatformHomeRealmResolver(
                platform_domains=frozenset({"integrena.io"}),
                platform_realm="org_platform",
                issuer="https://idp.integrena.com",
                client_id="cli_platform",
            ),
        ),
        fallback=GlobalHomeRealmResolver(
            issuer="https://idp.integrena.com",
            client_id="cli_global",
        ),
    )

    ent = await hrd.execute(ResolveHomeRealmCommand(email="Ada@Verified-Ent.COM"))
    assert ent.realm == "org_ent"
    assert ent.require_sso is True
    assert ent.tenant_id == "tnt_ent"
    assert ent.client_id == "cli_org_ent"

    plat = await hrd.execute(ResolveHomeRealmCommand(email="ops@integrena.io"))
    assert plat.realm == "org_platform"
    assert plat.tenant_id is None

    # Anti-enumeration: unverified domain routes identically to unknown domains.
    unverified_res = await hrd.execute(ResolveHomeRealmCommand(email="user@unverified-ent.com"))
    unknown_res = await hrd.execute(ResolveHomeRealmCommand(email="nobody@unknown.example"))
    assert unverified_res.realm == DEFAULT_GLOBAL_ORGANIZATION
    assert unknown_res.realm == DEFAULT_GLOBAL_ORGANIZATION
    assert unverified_res.client_id == unknown_res.client_id == "cli_global"
