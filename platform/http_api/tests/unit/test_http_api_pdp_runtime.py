"""Unit tests for Layer-1 LocalPdpAuthzRuntime fail-closed verification."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from authz import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzReasonCode,
    AuthzRequest,
    PlatformCapability,
    TokenClaims,
)
from http_api import LocalPdpAuthzRuntime
from seedwork import DomainError, ErrorCategory, Result


class _StubVerifier:
    def __init__(
        self,
        *,
        result: Result[TokenClaims, DomainError] | None = None,
        crash: bool = False,
    ) -> None:
        self._result = result
        self._crash = crash

    async def verify(self, raw_token: str) -> Result[TokenClaims, DomainError]:
        _ = raw_token
        if self._crash:
            raise RuntimeError("jwks crash")
        if self._result is not None:
            return self._result
        return Result.ok(
            TokenClaims(
                subject="usr-1",
                issuer="https://idp.local",
                audiences=("integrena-api",),
                actor_type=ActorType.HUMAN,
                email="op@utility.test",
                jti="jti-1",
                issued_at=datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
                expires_at=datetime(2026, 12, 17, 13, 0, tzinfo=UTC),
                mfa_verified=True,
                token_scopes=("openid",),
                bound_org_unit_id="opco_root",
            )
        )


class _StubPdpEngine:
    def __init__(self, *, allow: bool = True, crash: bool = False) -> None:
        self._allow = allow
        self._crash = crash

    async def evaluate(self, request: AuthzRequest) -> AuthzDecision:
        _ = request
        if self._crash:
            raise RuntimeError("pdp crash")
        if self._allow:
            return AuthzDecision(
                effect=AuthzEffect.ALLOW,
                reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                effective_role_ids=("role_viewer",),
            )
        return AuthzDecision(
            effect=AuthzEffect.DENY,
            reason_code=AuthzReasonCode.DENIED_MISSING_CAPABILITY,
            effective_role_ids=(),
        )


@pytest.mark.unit
async def test_local_pdp_authz_runtime_rejects_missing_bearer_token() -> None:
    rt = LocalPdpAuthzRuntime(token_verifier=_StubVerifier(), pdp_engine=_StubPdpEngine())
    res = await rt.authorize_request(
        bearer_token=None,
        required_capability=PlatformCapability.OPS_VIEWER,
        resource_type="workflows",
    )
    assert res.is_err
    assert res.unwrap_err().category is ErrorCategory.AUTHENTICATION


@pytest.mark.unit
async def test_local_pdp_authz_runtime_fails_closed_on_verifier_crash() -> None:
    rt = LocalPdpAuthzRuntime(
        token_verifier=_StubVerifier(crash=True),
        pdp_engine=_StubPdpEngine(),
    )
    res = await rt.authorize_request(
        bearer_token="tok",
        required_capability=PlatformCapability.OPS_VIEWER,
        resource_type="workflows",
    )
    assert res.is_err
    assert res.unwrap_err().category is ErrorCategory.TRANSIENT
    assert res.unwrap_err().code == AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value


@pytest.mark.unit
async def test_local_pdp_authz_runtime_fails_closed_on_pdp_crash() -> None:
    rt = LocalPdpAuthzRuntime(
        token_verifier=_StubVerifier(),
        pdp_engine=_StubPdpEngine(crash=True),
    )
    res = await rt.authorize_request(
        bearer_token="tok",
        required_capability=PlatformCapability.OPS_VIEWER,
        resource_type="workflows",
    )
    assert res.is_err
    assert res.unwrap_err().category is ErrorCategory.TRANSIENT
    assert res.unwrap_err().code == AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value


@pytest.mark.unit
async def test_local_pdp_authz_runtime_returns_authenticated_operator_on_allow() -> None:
    rt = LocalPdpAuthzRuntime(token_verifier=_StubVerifier(), pdp_engine=_StubPdpEngine())
    res = await rt.authorize_request(
        bearer_token="tok",
        required_capability=PlatformCapability.OPS_VIEWER,
        resource_type="workflows",
    )
    assert res.is_ok
    op = res.unwrap()
    assert op.subject == "usr-1"
    assert op.org_unit_id == "opco_root"
    assert op.roles == ("role_viewer",)
