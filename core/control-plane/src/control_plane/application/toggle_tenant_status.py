"""Use Case for activating or suspending a SaaS tenant across Control Plane + Data Plane."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from control_plane.domain import SaaSTenant, ShardState, TenantLifecycleStatus, TenantRoutingStatus
from control_plane.ports import SaaSTenantRepositoryPort, ShardPlacementPort
from seedwork import DomainError, NotFoundError, Result, normalize_optional_utc


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ToggleTenantStatusCommand:
    """Activate or suspend an existing SaaS tenant across Control Plane + shard directory."""

    tenant_id: str
    active: bool


class ToggleTenantStatusUseCase:
    """Synchronizes commercial tenant lifecycle status and Data Plane shard routing."""

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        shard_placement: ShardPlacementPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._tenants = tenants
        self._placement = shard_placement
        self._clock = clock

    async def execute(self, command: ToggleTenantStatusCommand) -> Result[SaaSTenant, DomainError]:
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

        new_lifecycle = (
            TenantLifecycleStatus.ACTIVE if command.active else TenantLifecycleStatus.SUSPENDED
        )
        updated = SaaSTenant(
            tenant_id=tenant.tenant_id,
            name=tenant.name,
            slug=tenant.slug,
            plan_tier=tenant.plan_tier,
            root_org_unit_id=tenant.root_org_unit_id,
            lifecycle_status=new_lifecycle,
            idp_issuer=tenant.idp_issuer,
            idp_realm_name=tenant.idp_realm_name,
            created_at_utc=tenant.created_at_utc,
            updated_at_utc=now_res.unwrap(),
        )
        saved = await self._tenants.save(updated)
        if saved.is_err:
            return Result.fail(saved.unwrap_err())

        route_res = await self._placement.update_tenant_routing_state(
            tenant_id=tenant.tenant_id,
            tenant_status=(
                TenantRoutingStatus.ACTIVE if command.active else TenantRoutingStatus.SUSPENDED
            ),
            binding_status=ShardState.ACTIVE if command.active else ShardState.INACTIVE,
        )
        if route_res.is_err:
            return Result.fail(route_res.unwrap_err())
        return saved


__all__ = ["ToggleTenantStatusCommand", "ToggleTenantStatusUseCase"]
