"""Use Case for removing a user's membership cleanly without breaking shared-realm siblings."""

from __future__ import annotations

from dataclasses import dataclass

from control_plane.ports import MembershipRepositoryPort, SaaSTenantRepositoryPort
from identity.domain import DEFAULT_GLOBAL_ORGANIZATION
from identity.ports import ExternalIdentityRepositoryPort, IdentityProviderAdminPort
from seedwork import DomainError, NotFoundError, Result


@dataclass(frozen=True)
class RemoveTenantUserCommand:
    """Remove a user's membership from ``tenant_id`` (shared-realm safe)."""

    tenant_id: str
    user_id: str


class RemoveTenantUserUseCase:
    """Deletes IdP user strictly when isolated realm or last membership, BEFORE deleting DB row."""

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        memberships: MembershipRepositoryPort,
        external_identities: ExternalIdentityRepositoryPort,
        idp_admin: IdentityProviderAdminPort,
    ) -> None:
        self._tenants = tenants
        self._memberships = memberships
        self._ext = external_identities
        self._idp_admin = idp_admin

    async def execute(self, command: RemoveTenantUserCommand) -> Result[None, DomainError]:
        tenant = await self._tenants.get_by_id(command.tenant_id)
        if tenant is None:
            return Result.fail(
                NotFoundError(
                    code="TENANT_NOT_FOUND", message=f"Tenant '{command.tenant_id}' not found."
                )
            )
        member = await self._memberships.get_for_user_and_tenant(
            tenant_id=command.tenant_id, user_id=command.user_id
        )
        if member is None:
            return Result.fail(
                NotFoundError(
                    code="MEMBERSHIP_NOT_FOUND",
                    message=(
                        f"User '{command.user_id}' has no membership in tenant '{command.tenant_id}'."
                    ),
                )
            )

        active_count = await self._memberships.count_active_for_user(command.user_id)
        remaining_after = max(0, active_count - (1 if member.is_active else 0))
        if tenant.has_isolated_realm or remaining_after == 0:
            realm = tenant.idp_realm_name or DEFAULT_GLOBAL_ORGANIZATION
            links = await self._ext.list_for_user(command.user_id)
            for link in links:
                if link.idp_realm_name == realm:
                    idp_res = await self._idp_admin.delete_user(
                        realm=realm,
                        external_subject=link.idp_subject,
                    )
                    if idp_res.is_err:
                        return Result.fail(idp_res.unwrap_err())

        return await self._memberships.delete(tenant_id=command.tenant_id, user_id=command.user_id)


__all__ = ["RemoveTenantUserCommand", "RemoveTenantUserUseCase"]
