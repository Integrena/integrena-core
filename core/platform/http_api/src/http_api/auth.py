"""Fail-closed FastAPI authentication dependency, client IP resolution, and PII visibility guard."""

from __future__ import annotations

import ipaddress
import math
from collections.abc import AsyncIterator
from typing import Final

import structlog
from fastapi import HTTPException, Request

from authz import AuthzReasonCode, PlatformCapability
from http_api.errors import raise_http_for_domain_error
from http_api.host import get_api_host
from http_api.ports import AuthenticatedOperator, PiiVisibilityMode
from security import scrub_string_value
from seedwork import AuthorizationError, ErrorCategory, TransientError

logger = structlog.get_logger(__name__)

TENANT_HEADER_NAME: Final[str] = "x-integrena-tenant-id"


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
    """Resolve authentic client IP safely behind trusted reverse proxies / K8s Ingress."""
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
    if category is ErrorCategory.AUTHENTICATION:
        return 401
    if category is ErrorCategory.AUTHORIZATION:
        return 403
    return 503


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
        clean_resource_type = resource_type.strip()
        if not clean_resource_type:
            raise ValueError("RequireCapability resource_type must be non-empty")
        clean_param: str | None = None
        if resource_id_param is not None:
            clean_param = resource_id_param.strip()
            if not clean_param:
                raise ValueError("RequireCapability resource_id_param must not be blank")
        self._capability: PlatformCapability | str = (
            capability if isinstance(capability, PlatformCapability) else clean_cap
        )
        self._capability_code = clean_cap
        self._resource_type = clean_resource_type
        self._resource_id_param = clean_param

    @property
    def capability_code(self) -> str:
        """Canonical string capability code enforced by this dependency."""
        return self._capability_code

    async def evaluate(self, request: Request) -> AuthenticatedOperator:
        host = get_api_host(request)
        if host.authz_runtime is None:
            logger.error("authz_runtime_unconfigured", path=request.url.path)
            raise HTTPException(
                status_code=503,
                detail={
                    "code": AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                    "message": "Authorization PDP runtime is unavailable (fail-closed).",
                    "remediation_hint": "Configure OIDC JWKS verifier and Local PDP on ApiHostServices.",
                },
            )
        token = extract_bearer_token(request.headers.get("authorization"))
        org_unit_header = request.headers.get("x-org-unit-id")
        tenant_header = request.headers.get(TENANT_HEADER_NAME)
        client_ip = resolve_client_ip(request, trusted_proxy_cidrs=host.trusted_proxy_cidrs)
        resource_id: str | None = None
        if self._resource_id_param is not None:
            raw_param = request.path_params.get(self._resource_id_param)
            resource_id = str(raw_param) if raw_param is not None else None
        try:
            res = await host.authz_runtime.authorize_request(
                bearer_token=token,
                required_capability=self._capability,
                resource_type=self._resource_type,
                resource_id=resource_id,
                org_unit_id=org_unit_header,
                client_ip=client_ip,
                requested_tenant_id=tenant_header,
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

    async def __call__(self, request: Request) -> AsyncIterator[AuthenticatedOperator]:
        operator = await self.evaluate(request)
        host = get_api_host(request)
        if host.tenant_context_binder is None:
            yield operator
            return
        try:
            with host.tenant_context_binder(operator):
                yield operator
        except PermissionError as exc:
            raise_http_for_domain_error(
                AuthorizationError(
                    code="MISSING_TENANT_CONTEXT",
                    message=str(exc),
                    remediation_hint="Authenticate via multi-tenant OIDC issuer with 'tenant_id' claim.",
                )
            )


async def resolve_resource_pii_visibility_mode(
    request: Request,
    *,
    operator: AuthenticatedOperator,
    resource_type: str,
    resource_id: str | None = None,
) -> PiiVisibilityMode:
    """Resolve PII unmask entitlement for any resource fail-closed against Local PDP runtime."""
    host = get_api_host(request)
    if host.authz_runtime is None:
        logger.error("pii_viewer_authz_runtime_unconfigured", resource_type=resource_type)
        raise_http_for_domain_error(
            TransientError(
                code="AUTHZ_UNAVAILABLE",
                message="Local PDP authorization runtime is unavailable.",
                remediation_hint="Configure AuthzRuntimePort before serving PII-protected payloads.",
            )
        )
    token = extract_bearer_token(request.headers.get("authorization"))
    if not token:
        return PiiVisibilityMode.MASKED
    tenant_header = request.headers.get(TENANT_HEADER_NAME) or operator.tenant_id
    try:
        res = await host.authz_runtime.authorize_request(
            bearer_token=token,
            required_capability=PlatformCapability.PII_VIEWER,
            resource_type=resource_type,
            resource_id=resource_id,
            org_unit_id=operator.org_unit_id,
            client_ip=operator.client_ip,
            requested_tenant_id=tenant_header,
        )
    except Exception:  # Fail-closed security boundary: any runtime error must return 503
        logger.exception(
            "pii_viewer_authz_runtime_unexpected_exception",
            resource_type=resource_type,
        )
        raise_http_for_domain_error(
            TransientError(
                code=AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                message="Authorization runtime failed unexpectedly (fail-closed).",
                remediation_hint="Inspect Operations API logs and Local PDP health.",
            )
        )
    if res.is_ok:
        return PiiVisibilityMode.UNMASKED
    err = res.unwrap_err()
    if isinstance(err, AuthorizationError):
        return PiiVisibilityMode.MASKED
    if err.category is ErrorCategory.INTERNAL:
        raise_http_for_domain_error(
            TransientError(
                code=AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                message="Authorization runtime failed unexpectedly (fail-closed).",
                remediation_hint="Inspect Operations API logs and Local PDP health.",
            )
        )
    raise_http_for_domain_error(err)
