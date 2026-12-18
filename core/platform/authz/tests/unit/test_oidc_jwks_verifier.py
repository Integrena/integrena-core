"""Unit tests for IdP-agnostic OidcJwksTokenVerifierAdapter (RS256, SSRF, aud/azp, iat, cooldown)."""

from __future__ import annotations

import ipaddress
import json
from datetime import UTC, datetime, timedelta

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from authz.adapters import (
    InMemoryGlobalAuthzCatalog,
    OidcJwksTokenVerifierAdapter,
    OidcTokenVerifierOptions,
)
from authz.domain import ActorType, TrustedIssuerDTO
from security import SsrfPolicy


class _PublicDnsResolver:
    async def resolve_ips(
        self, host: str
    ) -> tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, ...]:
        _ = host
        return (ipaddress.ip_address("93.184.216.34"),)


def _generate_rsa_keypair() -> tuple[rsa.RSAPrivateKey, dict[str, object]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pub_jwk_json = jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key())
    jwk_dict: dict[str, object] = json.loads(pub_jwk_json)
    return (private_key, jwk_dict)


@pytest.mark.unit
async def test_oidc_jwks_verifier_validates_rs256_with_cached_jwks() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "k1"
    jwks_fetches = [0]

    def _handler(request: httpx.Request) -> httpx.Response:
        jwks_fetches[0] += 1
        return httpx.Response(200, json={"keys": [pub_jwk]})

    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    token = jwt.encode(
        {
            "sub": "usr_alice",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
            "jti": "jti_1",
            "email": "alice@utility.example",
            "email_verified": True,
            "amr": ["pwd", "mfa"],
            "scope": "ops:viewer ops:operator",
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        first = await verifier.verify(token)
        second = await verifier.verify(token)

    assert first.is_ok
    assert second.is_ok
    assert jwks_fetches[0] == 1
    claims = first.unwrap()
    assert claims.subject == "usr_alice"
    assert claims.mfa_verified is True
    assert claims.actor_type is ActorType.HUMAN
    assert claims.token_scopes == ("ops:viewer", "ops:operator")


@pytest.mark.unit
async def test_oidc_jwks_verifier_blocks_private_imds_by_default() -> None:
    _, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "k1"
    priv_key, _ = _generate_rsa_keypair()
    issuer_url = "https://169.254.169.254/idp"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri="https://169.254.169.254/jwks",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    token = jwt.encode(
        {
            "sub": "usr_ssrf",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("SSRF must block before HTTP request")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(catalog=catalog, http_client=client)
        res = await verifier.verify(token)
    assert res.is_err
    assert res.unwrap_err().code == "OIDC_JWKS_UNAVAILABLE"


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_azp_as_audience_substitute() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "k1"
    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    # Token issued for a DIFFERENT audience ("ms-graph") with azp="integrena-api" must be rejected.
    token = jwt.encode(
        {
            "sub": "usr_deputy",
            "iss": issuer_url,
            "aud": "ms-graph",
            "azp": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"keys": [pub_jwk]}))
    ) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        res = await verifier.verify(token)
    assert res.is_err
    assert res.unwrap_err().code == "DENIED_UNAUTHENTICATED"


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_missing_iat_claim() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "k1"
    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    token_without_iat = jwt.encode(
        {
            "sub": "usr_no_iat",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"keys": [pub_jwk]}))
    ) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        res = await verifier.verify(token_without_iat)
    assert res.is_err
    assert res.unwrap_err().code == "DENIED_UNAUTHENTICATED"


@pytest.mark.unit
async def test_oidc_jwks_verifier_throttles_unknown_kid_amplification() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "known-kid"
    fetches = [0]

    def _handler(request: httpx.Request) -> httpx.Response:
        fetches[0] += 1
        return httpx.Response(200, json={"keys": [pub_jwk]})

    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    clock_val = [1000.0]

    def _make_tok(kid: str) -> str:
        return jwt.encode(
            {
                "sub": "usr_flood",
                "iss": issuer_url,
                "aud": "integrena-api",
                "exp": int((now + timedelta(minutes=10)).timestamp()),
                "iat": int(now.timestamp()),
            },
            priv_key,
            algorithm="RS256",
            headers={"kid": kid},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog,
            options=OidcTokenVerifierOptions(jwks_refresh_cooldown_seconds=30.0),
            http_client=client,
            resolver=_PublicDnsResolver(),
            clock=lambda: clock_val[0],
        )
        assert (await verifier.verify(_make_tok("known-kid"))).is_ok
        assert fetches[0] == 1
        # Unknown kid triggers at most 1 refresh within cooldown; subsequent unknown kids do not refetch.
        assert (await verifier.verify(_make_tok("rand-1"))).is_err
        assert fetches[0] == 2
        assert (await verifier.verify(_make_tok("rand-2"))).is_err
        assert (await verifier.verify(_make_tok("rand-3"))).is_err
        assert fetches[0] == 2


@pytest.mark.unit
async def test_oidc_jwks_verifier_ignores_encryption_keys() -> None:
    priv_sig, jwk_sig = _generate_rsa_keypair()
    _, jwk_enc = _generate_rsa_keypair()
    jwk_sig["kid"] = "shared-kid"
    jwk_sig["use"] = "sig"
    jwk_enc["kid"] = "shared-kid"
    jwk_enc["use"] = "enc"

    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    token = jwt.encode(
        {
            "sub": "usr_sig",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_sig,
        algorithm="RS256",
        headers={"kid": "shared-kid"},
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"keys": [jwk_sig, jwk_enc]})
        )
    ) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        res = await verifier.verify(token)
    assert res.is_ok


@pytest.mark.unit
async def test_oidc_jwks_verifier_recovers_on_in_place_key_rotation() -> None:
    _, jwk_old = _generate_rsa_keypair()
    priv_new, jwk_new = _generate_rsa_keypair()
    jwk_old["kid"] = "rot-kid"
    jwk_new["kid"] = "rot-kid"
    served_keys: list[dict[str, object]] = [jwk_old]
    fetches = [0]

    def _handler(request: httpx.Request) -> httpx.Response:
        fetches[0] += 1
        return httpx.Response(200, json={"keys": list(served_keys)})

    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    clock_val = [1000.0]
    token_new = jwt.encode(
        {
            "sub": "usr_bob",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_new,
        algorithm="RS256",
        headers={"kid": "rot-kid"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog,
            options=OidcTokenVerifierOptions(
                jwks_refresh_cooldown_seconds=30.0,
                ssrf_policy=SsrfPolicy(),
            ),
            http_client=client,
            resolver=_PublicDnsResolver(),
            clock=lambda: clock_val[0],
        )
        served_keys[0] = jwk_old
        warm_res = await verifier.verify(token_new)
        assert warm_res.is_err

        served_keys[0] = jwk_new
        clock_val[0] = 1040.0
        rotated_res = await verifier.verify(token_new)
        assert rotated_res.is_ok
        assert rotated_res.unwrap().subject == "usr_bob"
        assert fetches[0] >= 2


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_untrusted_issuer() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "k1"
    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    untrusted_token = jwt.encode(
        {
            "sub": "usr_evil",
            "iss": "https://evil.example",
            "aud": "integrena-api",
            "exp": int((datetime.now(UTC) + timedelta(hours=1)).timestamp()),
            "iat": int(datetime.now(UTC).timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"keys": [pub_jwk]}))
    ) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        assert (await verifier.verify("")).is_err
        assert (await verifier.verify("not-a-jwt")).is_err
        untrusted_res = await verifier.verify(untrusted_token)
        assert untrusted_res.is_err
        assert untrusted_res.unwrap_err().code == "DENIED_UNTRUSTED_ISSUER"


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_expired_token() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "k1"
    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    past = datetime.now(UTC) - timedelta(hours=2)
    expired_token = jwt.encode(
        {
            "sub": "usr_exp",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int(past.timestamp()),
            "iat": int((past - timedelta(minutes=5)).timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"keys": [pub_jwk]}))
    ) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        expired_res = await verifier.verify(expired_token)
        assert expired_res.is_err
        assert expired_res.unwrap_err().code == "DENIED_UNAUTHENTICATED"


@pytest.mark.unit
def test_trusted_issuer_dto_rejects_empty_audiences() -> None:
    with pytest.raises(ValueError, match="allowed_audiences"):
        TrustedIssuerDTO(issuer_url="https://idp.example", allowed_audiences=())
    with pytest.raises(ValueError, match="host_header_override"):
        TrustedIssuerDTO(
            issuer_url="https://idp.example",
            allowed_audiences=("api",),
            host_header_override="bad\r\nhost",
        )


@pytest.mark.unit
def test_oidc_verifier_options_rejects_non_finite_leeway() -> None:
    with pytest.raises(ValueError, match="leeway_seconds"):
        OidcTokenVerifierOptions(leeway_seconds=float("inf"))
    with pytest.raises(ValueError, match="jwks_ttl_seconds"):
        OidcTokenVerifierOptions(jwks_ttl_seconds=float("nan"))


@pytest.mark.unit
async def test_oidc_jwks_verifier_loads_discovery_enforces_issuer_match_azp() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "disc-k1"
    pub_jwk["alg"] = "RS256"
    issuer_url = "https://idp.utility.example/realms/grid"

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/.well-known/openid-configuration"):
            return httpx.Response(
                200,
                json={"issuer": issuer_url, "jwks_uri": f"{issuer_url}/jwks"},
            )
        return httpx.Response(200, json={"keys": [pub_jwk]})

    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                allowed_audiences=("integrena-api",),
                allowed_azp=("cockpit-web",),
            ),
        )
    )
    now = datetime.now(UTC)
    good_token = jwt.encode(
        {
            "sub": "usr_disc",
            "iss": issuer_url,
            "aud": ["integrena-api"],
            "azp": "cockpit-web",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "disc-k1"},
    )
    bad_azp_token = jwt.encode(
        {
            "sub": "usr_disc",
            "iss": issuer_url,
            "aud": ["integrena-api"],
            "azp": "rogue-client",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "disc-k1"},
    )
    future_iat_token = jwt.encode(
        {
            "sub": "usr_future",
            "iss": issuer_url,
            "aud": "integrena-api",
            "azp": "cockpit-web",
            "exp": int((now + timedelta(hours=2)).timestamp()),
            "iat": int((now + timedelta(hours=1)).timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "disc-k1"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        ok = await verifier.verify(good_token)
        assert ok.is_ok
        assert ok.unwrap().azp == "cockpit-web"

        bad_azp = await verifier.verify(bad_azp_token)
        assert bad_azp.is_err
        assert bad_azp.unwrap_err().code == "DENIED_UNAUTHENTICATED"

        future_iat = await verifier.verify(future_iat_token)
        assert future_iat.is_err
        assert future_iat.unwrap_err().code == "DENIED_UNAUTHENTICATED"

        oversized = await verifier.verify("a" * 20_000)
        assert oversized.is_err
        verifier.invalidate_issuer(issuer_url)


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_discovery_issuer_mismatch() -> None:
    priv_key, _ = _generate_rsa_keypair()
    issuer_url = "https://idp.utility.example/realms/grid"

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"issuer": "https://other-idp.example", "jwks_uri": f"{issuer_url}/jwks"},
        )

    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    tok = jwt.encode(
        {
            "sub": "usr_1",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        res = await verifier.verify(tok)
    assert res.is_err
    assert res.unwrap_err().code == "OIDC_JWKS_UNAVAILABLE"


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_oversized_jwks_body() -> None:
    priv_key, _ = _generate_rsa_keypair()
    issuer_url = "https://idp.utility.example/realms/grid"

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"x" * 2048)

    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    tok = jwt.encode(
        {
            "sub": "usr_1",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog,
            options=OidcTokenVerifierOptions(max_jwks_response_bytes=256),
            http_client=client,
            resolver=_PublicDnsResolver(),
        )
        res = await verifier.verify(tok)
    assert res.is_err
    assert res.unwrap_err().code == "OIDC_JWKS_UNAVAILABLE"


@pytest.mark.unit
async def test_oidc_jwks_verifier_backs_off_cold_start_fetch_failures() -> None:
    priv_key, _ = _generate_rsa_keypair()
    issuer_url = "https://idp.utility.example/realms/grid"
    fetches = [0]

    def _handler(request: httpx.Request) -> httpx.Response:
        fetches[0] += 1
        return httpx.Response(503, text="upstream down")

    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    clock_val = [100.0]
    tok = jwt.encode(
        {
            "sub": "usr_1",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog,
            options=OidcTokenVerifierOptions(jwks_refresh_cooldown_seconds=30.0),
            http_client=client,
            resolver=_PublicDnsResolver(),
            clock=lambda: clock_val[0],
        )
        first = await verifier.verify(tok)
        second = await verifier.verify(tok)
        clock_val[0] = 135.0
        third = await verifier.verify(tok)
    assert first.unwrap_err().code == "OIDC_JWKS_UNAVAILABLE"
    assert second.unwrap_err().code == "OIDC_JWKS_UNAVAILABLE"
    assert third.unwrap_err().code == "OIDC_JWKS_UNAVAILABLE"
    assert fetches[0] == 2


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_discovery_missing_issuer_claim() -> None:
    priv_key, _ = _generate_rsa_keypair()
    issuer_url = "https://idp.utility.example/realms/grid"

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/.well-known/openid-configuration"):
            return httpx.Response(200, json={"jwks_uri": f"{issuer_url}/certs"})
        raise AssertionError("JWKS must not be fetched when discovery lacks issuer")

    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=None,
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    tok = jwt.encode(
        {
            "sub": "usr_1",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": int((now + timedelta(minutes=10)).timestamp()),
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        res = await verifier.verify(tok)
    assert res.is_err
    assert res.unwrap_err().code == "OIDC_JWKS_UNAVAILABLE"


@pytest.mark.unit
async def test_oidc_jwks_verifier_rejects_extreme_exp_overflow_timestamp() -> None:
    priv_key, pub_jwk = _generate_rsa_keypair()
    pub_jwk["kid"] = "k1"
    issuer_url = "https://idp.utility.example/realms/grid"
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url=issuer_url,
                jwks_uri=f"{issuer_url}/certs",
                allowed_audiences=("integrena-api",),
            ),
        )
    )
    now = datetime.now(UTC)
    tok = jwt.encode(
        {
            "sub": "usr_overflow",
            "iss": issuer_url,
            "aud": "integrena-api",
            "exp": 1e20,
            "iat": int(now.timestamp()),
        },
        priv_key,
        algorithm="RS256",
        headers={"kid": "k1"},
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"keys": [pub_jwk]}))
    ) as client:
        verifier = OidcJwksTokenVerifierAdapter(
            catalog=catalog, http_client=client, resolver=_PublicDnsResolver()
        )
        res = await verifier.verify(tok)
    assert res.is_err
    assert res.unwrap_err().code == "DENIED_UNAUTHENTICATED"
