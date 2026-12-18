"""JWT-verified request tenant scope resolution and tenant-scoped Authz directory adapter."""

from __future__ import annotations

from collections.abc import Sequence

from authz import (
    AuthzDirectoryPort,
    AuthzReasonCode,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PrincipalSnapshotDTO,
    ResolvedTenantRequestScope,
    RoleDefinitionDTO,
    TenantRequestScopeResolverPort,
    TokenClaims,
)
from seedwork import AuthorizationError, DomainError, Result
from sharding.domain.context import validate_app_slug, validate_tenant_id


def default_tenant_root_org_unit_id(tenant_id: str) -> str:
    """Return canonical ltree root org_unit_id derived from a validated tenant identifier."""
    sanitized = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in tenant_id.strip())
    return f"org_{sanitized}"


class AuthzTenantScopeResolver(TenantRequestScopeResolverPort):
    """Fail-closed TenantRequestScopeResolverPort validating signed JWT claims against headers."""

    def __init__(self, *, app_slug: str = "platform") -> None:
        app_res = validate_app_slug(app_slug)
        if app_res.is_err:
            raise ValueError(app_res.unwrap_err().message)
        self._app_slug = app_res.unwrap()

    def resolve_from_claims(
        self,
        *,
        claims: TokenClaims,
        requested_org_unit_id: str | None,
        requested_tenant_id: str | None,
    ) -> Result[ResolvedTenantRequestScope, DomainError]:
        raw_claim_tid = claims.tenant_id.strip() if claims.tenant_id else ""
        if not raw_claim_tid:
            return Result.fail(
                AuthorizationError(
                    code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER.value,
                    message="Authenticated JWT missing required 'tenant_id' claim.",
                    remediation_hint="Configure OIDC token mapper to include a verified 'tenant_id' claim.",
                )
            )
        tid_res = validate_tenant_id(raw_claim_tid)
        if tid_res.is_err:
            return Result.fail(
                AuthorizationError(
                    code=AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER.value,
                    message=tid_res.unwrap_err().message,
                    remediation_hint="Provide a valid alphanumeric 'tenant_id' claim in OIDC JWT.",
                )
            )
        tenant_id = tid_res.unwrap()

        if requested_tenant_id is not None and requested_tenant_id.strip():
            clean_header_tid = requested_tenant_id.strip()
            if clean_header_tid != tenant_id:
                return Result.fail(
                    AuthorizationError(
                        code="TENANT_CLAIM_MISMATCH",
                        message=(
                            f"Requested tenant header '{clean_header_tid}' does not match "
                            f"verified token tenant '{tenant_id}'."
                        ),
                        remediation_hint="Omit x-integrena-tenant-id or match your authenticated tenant claim.",
                    )
                )

        root_org = default_tenant_root_org_unit_id(tenant_id)
        explicit_org = requested_org_unit_id.strip() or None if requested_org_unit_id else None
        bound_org = claims.bound_org_unit_id.strip() if claims.bound_org_unit_id else None
        effective_org = explicit_org or bound_org or root_org

        return Result.ok(
            ResolvedTenantRequestScope(
                tenant_id=tenant_id,
                app_slug=self._app_slug,
                isolation_scope=f"tenant:{tenant_id}",
                required_root_org_unit_id=root_org,
                org_unit_id=effective_org,
            )
        )


class TenantRootAuthzDirectoryAdapter(AuthzDirectoryPort):
    """AuthzDirectoryPort delegating to base directory with tenant root org-unit resolution."""

    def __init__(self, *, base_directory: AuthzDirectoryPort) -> None:
        self._base = base_directory

    async def get_principal_snapshot(self, user_id: str) -> PrincipalSnapshotDTO | None:
        return await self._base.get_principal_snapshot(user_id)

    async def get_org_unit_ancestor_chain(self, org_unit_id: str) -> tuple[OrgUnitNodeDTO, ...]:
        existing = await self._base.get_org_unit_ancestor_chain(org_unit_id)
        if existing:
            return existing
        clean_org = org_unit_id.strip()
        if clean_org.startswith("org_") and len(clean_org) > 4:
            return (
                OrgUnitNodeDTO(
                    org_unit_id=clean_org,
                    name=clean_org,
                    level=OrgUnitLevel.OPERATING_COMPANY,
                    hierarchy_path=clean_org,
                    status="active",
                ),
            )
        return ()

    async def get_roles_by_ids(self, role_ids: Sequence[str]) -> dict[str, RoleDefinitionDTO]:
        return await self._base.get_roles_by_ids(role_ids)
