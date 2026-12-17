"""Use case for listing Canonical Data Explorer entity catalog with live counts."""

from __future__ import annotations

from energy_api_plugin.application.data_explorer.dtos import EntityCatalogEntryDto
from energy_api_plugin.application.data_explorer.handlers import default_entity_handler_registry
from energy_api_plugin.application.data_explorer.registry import EntityHandlerRegistry
from energy_api_plugin.ports import EnergyOpsStorePort
from seedwork import DomainError, Result


class ListDataEntitiesUseCase:
    """Return the canonical entity catalog with live record counts."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        registry: EntityHandlerRegistry | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._registry = registry if registry is not None else default_entity_handler_registry()

    async def execute(self) -> Result[tuple[EntityCatalogEntryDto, ...], DomainError]:
        raw_counts = await self._ops_store.get_entity_catalog_counts()
        return Result.ok(
            tuple(
                EntityCatalogEntryDto(
                    spec=handler.spec,
                    total_count=raw_counts.get(handler.spec.entity_key.value, 0),
                )
                for handler in self._registry.handlers
            )
        )
