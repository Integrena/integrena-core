"""Use Case for suspending or re-activating a user's membership safely across shared realms."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from control_plane.domain import TenantMembership
from control_plane.ports import MembershipRepositoryPort, SaaSTenantRepositoryPort
from identity.domain import DEFAULT_GLOBAL_ORGANIZATION, UserAccountStatus
from identity.ports import (
    ExternalIdentityRepositoryPort,
    IdentityProviderAdminPort,
    UserDirectoryRepositoryPort,
)
from seedwork import ConflictError, DomainError, NotFoundError, Result, normalize_optional_utc


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ToggleTenantUserStatusCommand:
    """Activate or deactivate one user's membership inside ``tenant_id``."""

    tenant_id: str
    user_id: str
    active: bool


class ToggleTenantUserStatusUseCase:
    """IdP-first shared-realm safety: syncs IdP before committing DB membership change."""

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        users: UserDirectoryRepositoryPort,
        memberships: MembershipRepositoryPort,
        external_identities: ExternalIdentityRepositoryPort,
        idp_admin: IdentityProviderAdminPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._tenants = tenants
        self._users = users
        self._memberships = memberships
        self._ext = external_identities
        self._idp_admin = idp_admin
        self._clock = clock

    async def execute(
        self, command: ToggleTenantUserStatusCommand
    ) -> Result[TenantMembership, DomainError]:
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
        if command.active:
            user = await self._users.get_by_id(command.user_id)
            if user is not None and user.status is not UserAccountStatus.ACTIVE:
                return Result.fail(
                    ConflictError(
                        code="USER_GLOBALLY_SUSPENDED",
                        message=f"User '{command.user_id}' is '{user.status.value}' globally.",
                    )
                )

        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())

        # Determine IdP sync BEFORE writing DB so failed IdP calls never leave DB diverged.
        active_count = await self._memberships.count_active_for_user(command.user_id)
        remaining_after = max(0, active_count - (1 if member.is_active else 0))
        should_sync_idp = tenant.has_isolated_realm or command.active or remaining_after == 0
        if should_sync_idp:
            realm = tenant.idp_realm_name or DEFAULT_GLOBAL_ORGANIZATION
            links = await self._ext.list_for_user(command.user_id)
            for link in links:
                if link.idp_realm_name == realm:
                    idp_res = await self._idp_admin.set_user_active(
                        realm=realm, external_subject=link.idp_subject, active=command.active
                    )
                    if idp_res.is_err:
                        return Result.fail(idp_res.unwrap_err())

        updated = TenantMembership(
            id=member.id,
            tenant_id=member.tenant_id,
            user_id=member.user_id,
            role_code=member.role_code,
            is_active=command.active,
            created_at_utc=member.created_at_utc,
            updated_at_utc=now_res.unwrap(),
        )
        return await self._memberships.save(updated)


__all__ = ["ToggleTenantUserStatusCommand", "ToggleTenantUserStatusUseCase"]
