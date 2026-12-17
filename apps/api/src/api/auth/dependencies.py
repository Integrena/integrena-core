"""Fail-closed OIDC + 4-Layer Local PDP FastAPI authentication and capability guards."""

from __future__ import annotations

import ipaddress
import math

import structlog
from fastapi import HTTPException, Request

from api.ports import ApiRuntime, AuthenticatedOperator, AuthzRuntimePort
from authz import (
    AuthorizationEnginePort,
    AuthzReasonCode,
    AuthzRequest,
    PlatformCapability,
    PrincipalContext,
    ResourceContext,
    TokenVerifierPort,
)
from security import scrub_string_value
from seedwork import (
    AuthenticationError,
    AuthorizationError,
    DomainError,
    ErrorCategory,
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


def extract_bearer_token(authorization_header: str | None) -> str | None:
    """Extract raw JWT token from an HTTP Authorization: Bearer <token> header."""
    if not authorization_header:
        return None
    parts = authorization_header.strip().split(maxsplit=1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    token = parts[1].strip()
    return token if token else None


def _parse_ip(raw: str | None) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    if not raw or not raw.strip():
        return None
    try:
        addr = ipaddress.ip_address(raw.strip())
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return addr.ipv4_mapped
    return addr


def _ip_in_trusted_proxies(
    addr: ipaddress.IPv4Address | ipaddress.IPv6Address,
    trusted_networks: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...],
) -> bool:
    return any(addr.version == net.version and addr in net for net in trusted_networks)


def resolve_client_ip(
    request: Request,
    *,
    trusted_proxy_cidrs: tuple[str, ...] = (),
) -> str | None:
    """Resolve authentic client IP safely behind trusted reverse proxies / K8s Ingress.

    Only parses ``X-Forwarded-For`` when the direct peer (``request.client.host``) belongs to
    ``trusted_proxy_cidrs``, picking the rightmost IP outside ``trusted_proxy_cidrs`` to defeat
    client-injected header spoofing.
    """
    peer_raw = request.client.host if request.client is not None else None
    peer_ip = _parse_ip(peer_raw)
    if peer_ip is None:
        return peer_raw
    if not trusted_proxy_cidrs:
        return str(peer_ip)

    networks: list[ipaddress.IPv4Network | ipaddress.IPv6Network] = []
    for cidr in trusted_proxy_cidrs:
        try:
            networks.append(ipaddress.ip_network(cidr.strip(), strict=False))
        except ValueError:
            continue
    trusted = tuple(networks)
    if not trusted or not _ip_in_trusted_proxies(peer_ip, trusted):
        return str(peer_ip)

    xff = request.headers.get("x-forwarded-for")
    if not xff:
        return str(peer_ip)
    hops = [part.strip() for part in xff.split(",") if part.strip()]
    for hop in reversed(hops):
        parsed = _parse_ip(hop)
        if parsed is None:
            return str(peer_ip)
        if not _ip_in_trusted_proxies(parsed, trusted):
            return str(parsed)
    return str(peer_ip)


def _authz_http_status_for_category(category: ErrorCategory) -> int:
    """Map an authz DomainError category strictly to 401, 403, or fail-closed 503."""
    if category is ErrorCategory.AUTHENTICATION:
        return 401
    if category is ErrorCategory.AUTHORIZATION:
        return 403
    return 503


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
        except (
            Exception
        ):  # Fail-closed security boundary: verifier failure must return 503 DENIED_PDP_UNAVAILABLE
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
        except (
            Exception
        ):  # Fail-closed security boundary: PDP error must return 503 DENIED_PDP_UNAVAILABLE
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


def get_api_runtime(request: Request) -> ApiRuntime:
    """Resolve ApiRuntime from app.state or fail closed with HTTP 503."""
    try:
        runtime = request.app.state.runtime
    except AttributeError:
        runtime = None
    if not isinstance(runtime, ApiRuntime):
        logger.error("api_runtime_missing_on_app_state")
        raise HTTPException(
            status_code=503,
            detail={
                "code": AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                "message": "Operations API runtime is not initialized.",
                "remediation_hint": "Verify ApiRuntime dependency wiring at FastAPI startup.",
            },
        )
    return runtime


class RequireCapability:
    """Strict fail-closed FastAPI dependency enforcing OIDC + 4-Layer Local PDP capability checks."""

    def __init__(
        self,
        capability: PlatformCapability | str,
        *,
        resource_type: str,
        resource_id_param: str | None = None,
    ) -> None:
        clean_cap = str(capability).strip()
        if not clean_cap or "*" in clean_cap:
            raise ValueError(
                "RequireCapability capability must be non-empty and must not contain wildcards"
            )
        self._capability: PlatformCapability | str = (
            capability if isinstance(capability, PlatformCapability) else clean_cap
        )
        self._capability_code = clean_cap
        self._resource_type = resource_type
        self._resource_id_param = resource_id_param

    @property
    def capability_code(self) -> str:
        """Canonical string capability code enforced by this dependency."""
        return self._capability_code

    async def __call__(self, request: Request) -> AuthenticatedOperator:
        runtime = get_api_runtime(request)
        if runtime.authz_runtime is None:
            logger.error("authz_runtime_unconfigured", path=request.url.path)
            raise HTTPException(
                status_code=503,
                detail={
                    "code": AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                    "message": "Authorization PDP runtime is unavailable (fail-closed).",
                    "remediation_hint": "Configure OIDC JWKS verifier and Local PDP on ApiRuntime.",
                },
            )
        token = extract_bearer_token(request.headers.get("authorization"))
        org_unit_header = request.headers.get("x-org-unit-id")
        client_ip = resolve_client_ip(request, trusted_proxy_cidrs=runtime.trusted_proxy_cidrs)
        if self._resource_id_param is not None:
            raw_param = request.path_params.get(self._resource_id_param)
            resource_id = str(raw_param) if raw_param is not None else None
        else:
            resource_id = next(
                (
                    str(request.path_params[k])
                    for k in ("slice_id", "delivery_id", "batch_id", "job_id")
                    if k in request.path_params
                ),
                None,
            )
        try:
            res = await runtime.authz_runtime.authorize_request(
                bearer_token=token,
                required_capability=self._capability,
                resource_type=self._resource_type,
                resource_id=resource_id,
                org_unit_id=org_unit_header,
                client_ip=client_ip,
            )
        except Exception:  # Fail-closed security boundary: any runtime error must return 503
            logger.exception(
                "authz_runtime_unexpected_exception",
                path=request.url.path,
                capability=self._capability_code,
            )
            raise HTTPException(
                status_code=503,
                detail={
                    "code": AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                    "message": "Authorization runtime failed unexpectedly (fail-closed).",
                    "remediation_hint": "Inspect Operations API logs and Local PDP health.",
                },
            ) from None
        if res.is_err:
            err = res.unwrap_err()
            status_code = _authz_http_status_for_category(err.category)
            scrubbed_message = scrub_string_value(err.message)
            logger.error(
                "api_request_authz_rejected",
                path=request.url.path,
                capability=self._capability_code,
                error_code=err.code,
                error_category=err.category.value,
                status_code=status_code,
                message=scrubbed_message,
            )
            headers: dict[str, str] = {}
            if status_code == 401:
                headers["WWW-Authenticate"] = "Bearer"
            if err.retry_after_seconds is not None:
                headers["Retry-After"] = str(max(1, math.ceil(err.retry_after_seconds)))
            if err.category is ErrorCategory.INTERNAL:
                client_message = "Authorization runtime failed unexpectedly (fail-closed)."
                client_hint = "Inspect Operations API logs and Local PDP health."
            else:
                client_message = scrubbed_message
                client_hint = scrub_string_value(err.remediation_hint)
            raise HTTPException(
                status_code=status_code,
                detail={
                    "code": err.code,
                    "message": client_message,
                    "remediation_hint": client_hint,
                },
                headers=headers or None,
            )
        return res.unwrap()
