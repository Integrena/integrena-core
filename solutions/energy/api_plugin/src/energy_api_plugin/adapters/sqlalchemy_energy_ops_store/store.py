"""Composition root for the PostgreSQL EnergyOpsStorePort adapter."""

from __future__ import annotations

from energy_api_plugin.adapters.sqlalchemy_energy_ops_store._explorer_lists import (
    _EnergyExplorerListsMixin,
)
from energy_api_plugin.adapters.sqlalchemy_energy_ops_store._lineage import (
    search_lineage_snapshot as _search_lineage_snapshot,
)
from energy_api_plugin.adapters.sqlalchemy_energy_ops_store._ops_queries import (
    _EnergyOperationalQueriesMixin,
)
from energy_api_plugin.adapters.sqlalchemy_energy_ops_store._record_detail import (
    get_record_detail_snapshot as _get_record_detail_snapshot,
)
from energy_api_plugin.adapters.sqlalchemy_energy_ops_store._record_detail import (
    resolve_record_detail_loader as _resolve_record_detail_loader,
)
from energy_api_plugin.ports import (
    EnergyOpsStorePort,
    LineageDbSnapshot,
    RecordDetailSnapshot,
)


class SqlAlchemyEnergyOpsStore(
    _EnergyOperationalQueriesMixin, _EnergyExplorerListsMixin, EnergyOpsStorePort
):
    """Production PostgreSQL Energy operational store using REPEATABLE READ snapshot reads."""

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot:
        """Execute all <2s lineage lookups & correlation cross-links inside ONE DB session."""
        if not query.strip():
            return LineageDbSnapshot()
        async with self._read_only_snapshot_session() as session:
            return await _search_lineage_snapshot(session, query)

    async def get_record_detail_snapshot(
        self, *, entity_type: str, record_id: str
    ) -> RecordDetailSnapshot | None:
        """Resolve a canonical record detail snapshot via the Open-Closed loader registry."""
        clean_id = record_id.strip()
        if not clean_id:
            return None
        resolved = _resolve_record_detail_loader(entity_type)
        if resolved is None:
            return None
        async with self._read_only_snapshot_session() as session:
            return await _get_record_detail_snapshot(
                session,
                entity_type=entity_type,
                record_id=clean_id,
                resolved=resolved,
            )
