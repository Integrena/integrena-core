"""Unit tests for Control Plane identity domain aggregates and value objects."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from identity.domain import (
    DEFAULT_GLOBAL_ORGANIZATION,
    EmailDomainRoute,
    EnterpriseSsoConfig,
    ExternalIdentityLink,
    SsoProviderKind,
    TrustedIssuerConfig,
    UserAccountStatus,
    UserIdentity,
    UserStatusChanged,
    normalize_issuer_url,
    validate_email,
)


@pytest.mark.unit
def test_user_identity_creation_normalizes_email() -> None:
    now = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    res = UserIdentity.create(
        email="  Alice@Example.COM ",
        display_name="  ",
        now_utc=now,
    )
    assert res.is_ok
    user = res.unwrap()
    assert user.id.startswith("usr_")
    assert user.email == "alice@example.com"
    assert user.display_name == "alice"
    assert user.status is UserAccountStatus.ACTIVE


@pytest.mark.unit
def test_user_identity_rejects_invalid_email_or_naive_timestamp() -> None:
    now = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    assert validate_email("not-an-email").is_err
    assert UserIdentity.create(email="bad", display_name="X", now_utc=now).is_err
    assert UserIdentity.create(
        email="a@b.com",
        display_name="X",
        now_utc=datetime(2026, 12, 18, 10, 0),
    ).is_err


@pytest.mark.unit
def test_user_identity_status_transition_emits_domain_event() -> None:
    t0 = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 18, 11, 0, tzinfo=UTC)
    user = UserIdentity.create(email="op@example.com", display_name="Op", now_utc=t0).unwrap()

    assert user.set_status(UserAccountStatus.ACTIVE, now_utc=t1).is_ok
    assert user.domain_events == ()

    assert user.set_status(UserAccountStatus.SUSPENDED, now_utc=t1).is_ok
    assert user.status is UserAccountStatus.SUSPENDED
    events = user.pull_domain_events()
    assert len(events) == 1
    assert isinstance(events[0], UserStatusChanged)
    assert events[0].previous_status == "active"
    assert events[0].new_status == "suspended"


@pytest.mark.unit
def test_external_identity_link_validation() -> None:
    now = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    assert normalize_issuer_url("ftp://bad").is_err
    assert (
        ExternalIdentityLink.create(
            user_id="usr_1",
            idp_issuer="https://idp.example.com/",
            idp_subject="sub-1",
            idp_realm_name=DEFAULT_GLOBAL_ORGANIZATION,
            now_utc=now,
        )
        .unwrap()
        .idp_issuer
        == "https://idp.example.com"
    )
    assert ExternalIdentityLink.create(
        user_id="usr_1",
        idp_issuer="https://idp.example.com",
        idp_subject=" ",
        idp_realm_name="org_a",
        now_utc=now,
    ).is_err

    unverified = EmailDomainRoute.create(
        domain="Acme.COM",
        tenant_id="tnt_1",
        idp_issuer="https://sso.acme.com/",
        idp_realm_name="org_acme",
        now_utc=now,
        sso_enforced=True,
        verified_at_utc=None,
    ).unwrap()
    assert unverified.domain == "acme.com"
    assert unverified.is_verified is False
    assert EmailDomainRoute.create(
        domain="invalid domain",
        tenant_id="tnt_1",
        idp_issuer="https://sso.acme.com",
        idp_realm_name="org_acme",
        now_utc=now,
    ).is_err


@pytest.mark.unit
def test_trusted_issuer_config_normalization() -> None:
    now = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    issuer = TrustedIssuerConfig.create(
        issuer_url="https://idp.integrena.com/",
        allowed_audiences=("  api  ", ""),
        allowed_azp=(" client-1 ",),
        jwks_uri=" https://idp.integrena.com/.well-known/jwks ",
        host_header_override="idp.internal",
        now_utc=now,
    ).unwrap()
    assert issuer.id.startswith("iss_")
    assert issuer.issuer_url == "https://idp.integrena.com"
    assert issuer.allowed_audiences == ("api",)
    assert issuer.allowed_azp == ("client-1",)
    assert issuer.jwks_uri == "https://idp.integrena.com/.well-known/jwks"
    assert issuer.host_header_override == "idp.internal"

    assert TrustedIssuerConfig.create(
        issuer_url="https://idp.integrena.com",
        allowed_audiences=("api",),
        host_header_override="idp.internal\r\nx-injected",
        now_utc=now,
    ).is_err
    assert TrustedIssuerConfig.create(
        issuer_url="https://idp.integrena.com",
        allowed_audiences=("",),
        now_utc=now,
    ).is_err
    assert ExternalIdentityLink.create(
        user_id=" ",
        idp_issuer="https://idp.example.com",
        idp_subject="sub-1",
        idp_realm_name="org_a",
        now_utc=now,
    ).is_err
    assert EmailDomainRoute.create(
        domain="acme.com",
        tenant_id=" ",
        idp_issuer="https://idp.example.com",
        idp_realm_name="",
        now_utc=now,
    ).is_err
    sso = EnterpriseSsoConfig(
        protocol=SsoProviderKind.OIDC,
        issuer_url=" https://login.microsoftonline.com/t/v2.0/ ",
        client_id=" cid ",
    )
    assert sso.issuer_url == "https://login.microsoftonline.com/t/v2.0"
    assert sso.client_id == "cid"

    naive = datetime(2026, 12, 18, 10, 0)
    assert ExternalIdentityLink.create(
        user_id="usr_1",
        idp_issuer="https://idp.example.com",
        idp_subject="sub",
        idp_realm_name="org_a",
        now_utc=naive,
    ).is_err
    assert TrustedIssuerConfig.create(
        issuer_url="https://idp.example.com",
        allowed_audiences=("api",),
        now_utc=naive,
    ).is_err
    assert EmailDomainRoute.create(
        domain="acme.com",
        tenant_id="tnt_1",
        idp_issuer="https://idp.example.com",
        idp_realm_name="org_a",
        now_utc=naive,
    ).is_err
