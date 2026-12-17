"""Use case for cross-entity business-key orphan quality checks."""

from __future__ import annotations

from energy_api_plugin.application.data_explorer.dtos import OrphanQualityReportDto
from energy_api_plugin.ports import EnergyOpsStorePort
from seedwork import DomainError, Result


class GetOrphanQualityReportUseCase:
    """Compute cross-entity business-key referential integrity metrics without DB FKs."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(self) -> Result[OrphanQualityReportDto, DomainError]:
        checks = await self._ops_store.get_orphan_quality_checks()
        return Result.ok(
            OrphanQualityReportDto(
                total_orphan_count=sum(item.orphan_count for item in checks),
                checks=checks,
            )
        )
