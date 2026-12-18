"""Production AuthzRuntimePort adapter composing OIDC JWKS verification + 4-Layer Local PDP."""

from __future__ import annotations

import structlog

from authz import (
    AuthorizationEnginePort,
    AuthzReasonCode,
    AuthzRequest,
    PlatformCapability,
    PrincipalContext,
    ResourceContext,
    TokenVerifierPort,
)
from http_api.ports import AuthenticatedOperator, AuthzRuntimePort
from seedwork import (
    AuthenticationError,
    AuthorizationError,
    DomainError,
    Result,
    TransientError,
)

logger = structlog.get_logger(__name__)

_AUTHN_REASON_CODES: frozenset[AuthzReasonCode] = frozenset(
    {
        AuthzReasonCode.DENIED_UNAUTHENTICATED,
        AuthzReasonCode.DENIED_UNTRUSTED_ISSUER,
        AuthzReasonCode.DENIED_TOKEN_REVOKED,
    }
)


class LocalPdpAuthzRuntime(AuthzRuntimePort):
    """Production AuthzRuntimePort composing OIDC JWKS verification + 4-Layer Local PDP."""

    def __init__(
        self,
        *,
        token_verifier: TokenVerifierPort,
        pdp_engine: AuthorizationEnginePort,
        default_org_unit_id: str = "opco_root",
    ) -> None:
        if not default_org_unit_id.strip():
            raise ValueError("default_org_unit_id must be non-empty")
        self._token_verifier = token_verifier
        self._pdp_engine = pdp_engine
        self._default_org_unit_id = default_org_unit_id.strip()

    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        cap_code = str(required_capability).strip()
        if not cap_code or "*" in cap_code:
            return Result.fail(
                AuthorizationError(
                    code=AuthzReasonCode.DENIED_MISSING_CAPABILITY.value,
                    message="Required capability must be a concrete non-empty capability without wildcards.",
                    remediation_hint="Configure a valid platform or solution capability on the route.",
                )
            )
        if not bearer_token or not bearer_token.strip():
            return Result.fail(
                AuthenticationError(
                    code=AuthzReasonCode.DENIED_UNAUTHENTICATED.value,
                    message="Missing Bearer authorization token.",
                    remediation_hint="Authenticate via OIDC SSO and pass Authorization: Bearer <jwt>.",
                )
            )
        try:
            claims_res = await self._token_verifier.verify(bearer_token)
        except Exception:  # Fail-closed security boundary: verifier failure must return 503
            logger.exception("authz_token_verifier_crashed", resource_type=resource_type)
            return Result.fail(
                TransientError(
                    code=AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                    message="OIDC token verifier encountered an unexpected failure (fail-closed).",
                    remediation_hint="Inspect OIDC verifier logs and IdP connectivity.",
                )
            )
        if claims_res.is_err:
            return Result.fail(claims_res.unwrap_err())
        claims = claims_res.unwrap()

        target_org = (
            org_unit_id.strip()
            if org_unit_id and org_unit_id.strip()
            else (claims.bound_org_unit_id or self._default_org_unit_id)
        )
        principal = PrincipalContext(
            user_id=claims.subject,
            actor_type=claims.actor_type,
            email=claims.email,
            jti=claims.jti,
            token_issued_at=claims.issued_at,
            mfa_verified=claims.mfa_verified,
            client_ip=client_ip,
            token_scopes=claims.token_scopes,
            bound_org_unit_id=claims.bound_org_unit_id,
        )
        try:
            decision = await self._pdp_engine.evaluate(
                AuthzRequest(
                    principal=principal,
                    target_org_unit_id=target_org,
                    action=cap_code,
                    resource=ResourceContext(
                        resource_type=resource_type,
                        resource_id=resource_id,
                    ),
                )
            )
        except Exception:  # Fail-closed security boundary: PDP error must return 503
            logger.exception(
                "authz_pdp_engine_crashed",
                subject=claims.subject,
                org_unit_id=target_org,
                resource_type=resource_type,
            )
            return Result.fail(
                TransientError(
                    code=AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                    message="Authorization Local PDP encountered an unexpected failure (fail-closed).",
                    remediation_hint="Inspect Local PDP directory and PostgreSQL health.",
                )
            )
        if not decision.is_allowed:
            obligations_suffix = (
                f" Obligations: {', '.join(o.value for o in decision.obligations)}."
                if decision.obligations
                else ""
            )
            deny_message = (
                f"Access denied for capability '{cap_code}' "
                f"in org unit '{target_org}' ({decision.reason_code.value}).{obligations_suffix}"
            )
            deny_hint = "Verify org-unit membership, assigned role, and MFA/policy requirements."
            if decision.reason_code is AuthzReasonCode.DENIED_PDP_UNAVAILABLE:
                return Result.fail(
                    TransientError(
                        code=decision.reason_code.value,
                        message=deny_message,
                        remediation_hint=deny_hint,
                    )
                )
            if decision.reason_code in _AUTHN_REASON_CODES:
                return Result.fail(
                    AuthenticationError(
                        code=decision.reason_code.value,
                        message=deny_message,
                        remediation_hint=deny_hint,
                    )
                )
            return Result.fail(
                AuthorizationError(
                    code=decision.reason_code.value,
                    message=deny_message,
                    remediation_hint=deny_hint,
                )
            )
        return Result.ok(
            AuthenticatedOperator(
                subject=claims.subject,
                org_unit_id=target_org,
                actor_type=claims.actor_type,
                decision=decision,
                email=claims.email,
                mfa_verified=claims.mfa_verified,
                client_ip=client_ip,
                roles=decision.effective_role_ids,
            )
        )
