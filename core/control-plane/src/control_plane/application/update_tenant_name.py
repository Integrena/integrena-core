"""Use Case for renaming a Control Plane SaaS tenant."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from control_plane.domain import SaaSTenant
from control_plane.ports import SaaSTenantRepositoryPort
from seedwork import DomainError, NotFoundError, Result, ValidationError, normalize_optional_utc


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class UpdateTenantNameCommand:
    """Rename an existing SaaS tenant display name."""

    tenant_id: str
    name: str


class UpdateTenantNameUseCase:
    """Updates display metadata for a Control Plane tenant."""

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._tenants = tenants
        self._clock = clock

    async def execute(self, command: UpdateTenantNameCommand) -> Result[SaaSTenant, DomainError]:
        clean_name = command.name.strip()
        if not clean_name:
            return Result.fail(
                ValidationError(code="INVALID_TENANT_NAME", message="Tenant name is required.")
            )
        tenant = await self._tenants.get_by_id(command.tenant_id)
        if tenant is None:
            return Result.fail(
                NotFoundError(
                    code="TENANT_NOT_FOUND", message=f"Tenant '{command.tenant_id}' not found."
                )
            )
        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        return await self._tenants.save(
            SaaSTenant(
                tenant_id=tenant.tenant_id,
                name=clean_name,
                slug=tenant.slug,
                plan_tier=tenant.plan_tier,
                root_org_unit_id=tenant.root_org_unit_id,
                lifecycle_status=tenant.lifecycle_status,
                idp_issuer=tenant.idp_issuer,
                idp_realm_name=tenant.idp_realm_name,
                created_at_utc=tenant.created_at_utc,
                updated_at_utc=now_res.unwrap(),
            )
        )


__all__ = ["UpdateTenantNameCommand", "UpdateTenantNameUseCase"]
