"""Use Case for deleting a Control Plane SaaS tenant after suspending shard routing."""

from __future__ import annotations

from dataclasses import dataclass

from control_plane.domain import ShardState, TenantRoutingStatus
from control_plane.ports import SaaSTenantRepositoryPort, ShardPlacementPort
from seedwork import DomainError, NotFoundError, Result


@dataclass(frozen=True)
class DeleteTenantCommand:
    """Delete a tenant from the Control Plane directory after suspending shard routing."""

    tenant_id: str


class DeleteTenantUseCase:
    """Closes Data Plane shard routing before deleting a SaaS tenant."""

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        shard_placement: ShardPlacementPort,
    ) -> None:
        self._tenants = tenants
        self._placement = shard_placement

    async def execute(self, command: DeleteTenantCommand) -> Result[None, DomainError]:
        tenant = await self._tenants.get_by_id(command.tenant_id)
        if tenant is None:
            return Result.fail(
                NotFoundError(
                    code="TENANT_NOT_FOUND", message=f"Tenant '{command.tenant_id}' not found."
                )
            )
        route_res = await self._placement.update_tenant_routing_state(
            tenant_id=tenant.tenant_id,
            tenant_status=TenantRoutingStatus.SUSPENDED,
            binding_status=ShardState.INACTIVE,
        )
        if route_res.is_err:
            return Result.fail(route_res.unwrap_err())
        return await self._tenants.delete(tenant.tenant_id)


__all__ = ["DeleteTenantCommand", "DeleteTenantUseCase"]
