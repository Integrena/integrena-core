"""Unit tests for Anti-Pre-Hijack OIDC JIT User Provisioning."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from identity.application import JitProvisionUserCommand, JitProvisionUserUseCase
from identity.domain import (
    DEFAULT_GLOBAL_ORGANIZATION,
    EmailDomainRoute,
    TrustedIssuerConfig,
    UserIdentity,
    UserProvisionedJit,
)
from identity.testing import (
    InMemoryEmailDomainRouteRepository,
    InMemoryExternalIdentityRepository,
    InMemoryIdentityUnitOfWork,
    InMemoryTrustedIssuerDirectory,
    InMemoryUserDirectoryRepository,
)

_NOW = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)


def _build_jit_harness() -> tuple[
    JitProvisionUserUseCase,
    InMemoryUserDirectoryRepository,
    InMemoryExternalIdentityRepository,
    InMemoryEmailDomainRouteRepository,
    InMemoryTrustedIssuerDirectory,
]:
    users = InMemoryUserDirectoryRepository()
    ext = InMemoryExternalIdentityRepository()
    routes = InMemoryEmailDomainRouteRepository()
    issuers = InMemoryTrustedIssuerDirectory()
    uow = InMemoryIdentityUnitOfWork(users=users, external_identities=ext)
    uc = JitProvisionUserUseCase(
        uow=uow,
        domain_routes=routes,
        trusted_issuers=issuers,
        clock=lambda: _NOW,
    )
    return uc, users, ext, routes, issuers


@pytest.mark.unit
async def test_jit_rejects_untrusted_issuer_fail_closed() -> None:
    uc, _, _, _, _ = _build_jit_harness()
    res = await uc.execute(
        JitProvisionUserCommand(
            idp_issuer="https://evil.example.com",
            idp_subject="sub_1",
            idp_realm_name="org_evil",
            email="user@acme.com",
            email_verified=True,
            display_name="User",
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "UNTRUSTED_ISSUER"


@pytest.mark.unit
async def test_jit_rejects_empty_realm_name() -> None:
    uc, _, _, _, _ = _build_jit_harness()
    res = await uc.execute(
        JitProvisionUserCommand(
            idp_issuer="https://idp.integrena.test",
            idp_subject="sub_1",
            idp_realm_name="   ",
            email="user@acme.com",
            email_verified=True,
            display_name="User",
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_OIDC_SUBJECT"


@pytest.mark.unit
async def test_jit_provisions_new_user_idempotently() -> None:
    uc, users, ext, _, issuers = _build_jit_harness()
    issuer = TrustedIssuerConfig.create(
        issuer_url="https://idp.integrena.test",
        allowed_audiences=("integrena-api",),
        now_utc=_NOW,
    ).unwrap()
    await issuers.save(issuer)

    cmd = JitProvisionUserCommand(
        idp_issuer="https://idp.integrena.test/",
        idp_subject="sub_42",
        idp_realm_name=DEFAULT_GLOBAL_ORGANIZATION,
        email="NewUser@Acme.COM",
        email_verified=True,
        display_name="New User",
    )
    first = await uc.execute(cmd)
    assert first.is_ok
    assert first.unwrap().created is True
    assert first.unwrap().external_identity.idp_issuer == "https://idp.integrena.com".replace(
        ".com", ".test"
    )
    assert len(users.outbox_events) == 1
    assert isinstance(users.outbox_events[0], UserProvisionedJit)

    second = await uc.execute(cmd)
    assert second.is_ok
    assert second.unwrap().created is False
    assert second.unwrap().user_id == first.unwrap().user_id
    assert len(await ext.list_for_user(first.unwrap().user_id)) == 1


@pytest.mark.unit
async def test_jit_blocks_unverified_pre_hijack_email_collision() -> None:
    uc, users, _, routes, issuers = _build_jit_harness()
    await issuers.save(
        TrustedIssuerConfig.create(
            issuer_url="https://idp.integrena.test",
            allowed_audiences=("api",),
            now_utc=_NOW,
        ).unwrap()
    )
    existing = UserIdentity.create(
        email="victim@acme.com", display_name="Victim", now_utc=_NOW
    ).unwrap()
    await users.save(existing)

    # Even with email_verified=True, missing verified EmailDomainRoute must fail closed.
    blocked_no_route = await uc.execute(
        JitProvisionUserCommand(
            idp_issuer="https://idp.integrena.test",
            idp_subject="attacker_sub",
            idp_realm_name=DEFAULT_GLOBAL_ORGANIZATION,
            email="victim@acme.com",
            email_verified=True,
            display_name="Attacker",
        )
    )
    assert blocked_no_route.is_err
    assert blocked_no_route.unwrap_err().code == "EMAIL_LINK_REQUIRES_VERIFIED_SSO"

    # Unverified domain route also blocks auto-linking.
    await routes.save(
        EmailDomainRoute.create(
            domain="acme.com",
            tenant_id="tnt_acme",
            idp_issuer="https://idp.integrena.test",
            idp_realm_name="org_acme",
            now_utc=_NOW,
            verified_at_utc=None,
        ).unwrap()
    )
    blocked_unverified_domain = await uc.execute(
        JitProvisionUserCommand(
            idp_issuer="https://idp.integrena.test",
            idp_subject="attacker_sub_2",
            idp_realm_name="org_acme",
            email="victim@acme.com",
            email_verified=True,
            display_name="Attacker",
        )
    )
    assert blocked_unverified_domain.is_err
    assert blocked_unverified_domain.unwrap_err().code == "EMAIL_LINK_REQUIRES_VERIFIED_SSO"


@pytest.mark.unit
async def test_jit_links_existing_user_when_verified_enterprise_sso_matches() -> None:
    uc, users, ext, routes, issuers = _build_jit_harness()
    await issuers.save(
        TrustedIssuerConfig.create(
            issuer_url="https://sso.acme.com",
            allowed_audiences=("api",),
            now_utc=_NOW,
        ).unwrap()
    )
    existing = UserIdentity.create(
        email="alice@acme.com", display_name="Alice", now_utc=_NOW
    ).unwrap()
    await users.save(existing)
    await routes.save(
        EmailDomainRoute.create(
            domain="acme.com",
            tenant_id="tnt_acme",
            idp_issuer="https://sso.acme.com",
            idp_realm_name="org_acme",
            sso_enforced=True,
            verified_at_utc=_NOW,
            now_utc=_NOW,
        ).unwrap()
    )

    linked = await uc.execute(
        JitProvisionUserCommand(
            idp_issuer="https://sso.acme.com",
            idp_subject="entra_alice",
            idp_realm_name="org_acme",
            email="alice@acme.com",
            email_verified=True,
            display_name="Alice",
        )
    )
    assert linked.is_ok
    assert linked.unwrap().created is False
    assert linked.unwrap().user_id == existing.id
    assert len(await ext.list_for_user(existing.id)) == 1
