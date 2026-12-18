"""Canonical Energy Data Explorer paginated list queries and orphan integrity checks."""

from __future__ import annotations

from energy.api.adapters.sqlalchemy_energy_ops_store._base import _SqlAlchemyEnergyOpsBase
from energy.entities.models import (
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    GridTopology,
    MeterAsset,
    MeterHesBinding,
    OrphanCheckSummary,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from energy.entities.repositories import SqlAlchemyOpsReadRepository
from http_api import OpsPage


class _EnergyExplorerListsMixin(_SqlAlchemyEnergyOpsBase):
    """Paginated Data Explorer entity listings and referential quality checks."""

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterAsset]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_meter_assets(
                query=query,
                hes_vendor=hes_vendor,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_meter_assets(
                query=query,
                hes_vendor=hes_vendor,
                status=status,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServiceOrder]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_service_orders(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_service_orders(
                query=query, status=status, source_connection_id=source_connection_id
            )
            return OpsPage(items=items, total_count=total)

    async def list_work_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[WorkOrder]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_work_orders(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_work_orders(
                query=query, status=status, source_connection_id=source_connection_id
            )
            return OpsPage(items=items, total_count=total)

    async def list_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Consumer]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_consumers(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_consumers(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_premises(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Premise]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_premises(
                query=query,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_premises(
                query=query,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_service_points(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServicePoint]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_service_points(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_service_points(
                query=query,
                status=status,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterHesBinding]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_meter_hes_bindings(
                query=query,
                hes_vendor=hes_vendor,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_meter_hes_bindings(
                query=query,
                hes_vendor=hes_vendor,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[GridTopology]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_grid_topology(
                query=query,
                source_connection_id=source_connection_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_grid_topology(
                query=query,
                source_connection_id=source_connection_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommand]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_device_commands(
                query=query,
                status=status,
                hes_vendor=hes_vendor,
                batch_id=batch_id,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_device_commands(
                query=query,
                status=status,
                hes_vendor=hes_vendor,
                batch_id=batch_id,
            )
            return OpsPage(items=items, total_count=total)

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]:
        async with self._read_only_snapshot_session() as session:
            repo = SqlAlchemyOpsReadRepository(session)
            items = await repo.list_device_command_batches(
                status=status,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_device_command_batches(status=status)
            return OpsPage(items=items, total_count=total)

    async def get_orphan_quality_checks(self) -> tuple[OrphanCheckSummary, ...]:
        async with self._read_only_snapshot_session() as session:
            return await SqlAlchemyOpsReadRepository(session).get_orphan_quality_checks()
