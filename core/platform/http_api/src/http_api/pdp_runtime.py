"""Layer-1 LocalPdpAuthzRuntime wrapping OidcTokenVerifierPort + AuthorizationEnginePort."""

from __future__ import annotations

import structlog

from authz import (
    AuthorizationEnginePort,
    AuthzDecision,
    AuthzReasonCode,
    AuthzRequest,
    PlatformCapability,
    PrincipalContext,
    ResourceContext,
    TenantRequestScopeResolverPort,
    TokenClaims,
    TokenVerifierPort,
)
from http_api.ports import AuthenticatedOperator
from seedwork import (
    AuthenticationError,
    AuthorizationError,
    DomainError,
    Result,
    TransientError,
)

logger = structlog.get_logger(__name__)

_DEFAULT_ISOLATION_SCOPE = "default"

_AUTHN_REASON_CODES: frozenset[AuthzReasonCode] = frozenset(
    {
        AuthzReasonCode.DENIED_UNAUTHENTICATED,
        AuthzReasonCode.DENIED_UNTRUSTED_ISSUER,
        AuthzReasonCode.DENIED_TOKEN_REVOKED,
    }
)


def _map_deny_decision_to_error(
    *,
    decision: AuthzDecision,
    cap_code: str,
    target_org: str,
) -> DomainError:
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
        return TransientError(
            code=decision.reason_code.value,
            message=deny_message,
            remediation_hint=deny_hint,
        )
    if decision.reason_code in _AUTHN_REASON_CODES:
        return AuthenticationError(
            code=decision.reason_code.value,
            message=deny_message,
            remediation_hint=deny_hint,
        )
    return AuthorizationError(
        code=decision.reason_code.value,
        message=deny_message,
        remediation_hint=deny_hint,
    )


def _resolve_scope_and_root_org(
    *,
    default_org_unit_id: str | None,
    isolation_scope: str,
    required_root_org_unit_id: str | None,
) -> Result[tuple[str, str | None], DomainError]:
    clean_scope = isolation_scope.strip()
    if not clean_scope:
        return Result.fail(
            AuthorizationError(
                code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER.value,
                message="isolation_scope must be non-empty.",
                remediation_hint="Provide a non-empty isolation_scope.",
            )
        )
    clean_root: str | None = None
    if required_root_org_unit_id is not None:
        clean_root = required_root_org_unit_id.strip()
        if not clean_root:
            return Result.fail(
                AuthorizationError(
                    code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER.value,
                    message="required_root_org_unit_id must be non-empty when provided.",
                    remediation_hint="Provide a concrete root org_unit_id.",
                )
            )
    # Fail closed in multi-tenant hosts (default_org_unit_id is None) when caller omits scope or root org.
    if default_org_unit_id is None and (
        clean_scope == _DEFAULT_ISOLATION_SCOPE or clean_root is None
    ):
        return Result.fail(
            AuthorizationError(
                code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER.value,
                message=(
                    "Explicit non-default isolation_scope and required_root_org_unit_id "
                    "are required when no default org unit is configured."
                ),
                remediation_hint=(
                    "Resolve explicit isolation_scope and required_root_org_unit_id per request."
                ),
            )
        )
    return Result.ok((clean_scope, clean_root))


def _resolve_target_org(
    *,
    org_unit_id: str | None,
    claims: TokenClaims,
    default_org_unit_id: str | None,
) -> Result[str, DomainError]:
    explicit_org = org_unit_id.strip() if org_unit_id else ""
    bound_org = claims.bound_org_unit_id.strip() if claims.bound_org_unit_id else ""
    resolved_org = explicit_org or bound_org or default_org_unit_id
    if not resolved_org:
        return Result.fail(
            AuthorizationError(
                code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER.value,
                message="Target org_unit_id is required when no default org unit is configured.",
                remediation_hint="Include an authenticated organization claim or explicit org_unit_id.",
            )
        )
    return Result.ok(resolved_org)


class LocalPdpAuthzRuntime:
    """Layer-1 OIDC JWKS + 4-Layer Local PDP runtime implementing ``AuthzRuntimePort``."""

    def __init__(
        self,
        *,
        token_verifier: TokenVerifierPort,
        pdp_engine: AuthorizationEnginePort,
        default_org_unit_id: str | None = "opco_root",
        tenant_scope_resolver: TenantRequestScopeResolverPort | None = None,
    ) -> None:
        if default_org_unit_id is not None and not default_org_unit_id.strip():
            raise ValueError("default_org_unit_id must be non-empty when provided")
        self._token_verifier = token_verifier
        self._pdp_engine = pdp_engine
        self._default_org_unit_id: str | None = (
            default_org_unit_id.strip() if default_org_unit_id is not None else None
        )
        self._tenant_scope_resolver = tenant_scope_resolver

    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
        isolation_scope: str = _DEFAULT_ISOLATION_SCOPE,
        required_root_org_unit_id: str | None = None,
        requested_tenant_id: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        cap_code = str(required_capability).strip()
        if not cap_code or "*" in cap_code:
            return Result.fail(
                AuthorizationError(
                    code=AuthzReasonCode.DENIED_MISSING_CAPABILITY.value,
                    message="Required capability must be a concrete non-empty capability without wildcards.",
                    remediation_hint="Configure a valid platform or module capability on the route.",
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
        if self._tenant_scope_resolver is None:
            early_scope_res = _resolve_scope_and_root_org(
                default_org_unit_id=self._default_org_unit_id,
                isolation_scope=isolation_scope,
                required_root_org_unit_id=required_root_org_unit_id,
            )
            if early_scope_res.is_err:
                return Result.fail(early_scope_res.unwrap_err())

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

        resolved_tenant_id: str | None = None
        resolved_app_slug: str | None = None
        effective_org_unit_id = org_unit_id
        effective_isolation_scope = isolation_scope
        effective_root_org = required_root_org_unit_id
        if self._tenant_scope_resolver is not None:
            mt_scope_res = self._tenant_scope_resolver.resolve_from_claims(
                claims=claims,
                requested_org_unit_id=org_unit_id,
                requested_tenant_id=requested_tenant_id,
            )
            if mt_scope_res.is_err:
                return Result.fail(mt_scope_res.unwrap_err())
            mt_scope = mt_scope_res.unwrap()
            resolved_tenant_id = mt_scope.tenant_id
            resolved_app_slug = mt_scope.app_slug
            effective_isolation_scope = mt_scope.isolation_scope
            effective_root_org = mt_scope.required_root_org_unit_id
            if mt_scope.org_unit_id is not None:
                effective_org_unit_id = mt_scope.org_unit_id

        scope_res = _resolve_scope_and_root_org(
            default_org_unit_id=self._default_org_unit_id,
            isolation_scope=effective_isolation_scope,
            required_root_org_unit_id=effective_root_org,
        )
        if scope_res.is_err:
            return Result.fail(scope_res.unwrap_err())
        clean_scope, clean_root = scope_res.unwrap()

        target_org_res = _resolve_target_org(
            org_unit_id=effective_org_unit_id,
            claims=claims,
            default_org_unit_id=self._default_org_unit_id,
        )
        if target_org_res.is_err:
            return Result.fail(target_org_res.unwrap_err())
        target_org = target_org_res.unwrap()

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
                    isolation_scope=clean_scope,
                    required_root_org_unit_id=clean_root,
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
            return Result.fail(
                _map_deny_decision_to_error(
                    decision=decision,
                    cap_code=cap_code,
                    target_org=target_org,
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
                tenant_id=resolved_tenant_id,
                app_slug=resolved_app_slug,
            )
        )
