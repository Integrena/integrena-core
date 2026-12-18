"""24h operational health aggregates, entity catalog counts, and orphan integrity checks."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from sqlalchemy import ColumnElement, SQLColumnExpression, exists, func, or_, select

from energy.entities.models import (
    EnergyHealthMetricsSnapshot,
    ExtractionJobStatus,
    MeterEventCategory,
    MeterEventStatus,
    MeterLifecycleStatus,
    OrphanCheckSummary,
)
from energy.entities.repositories.ops_read._common import _OpsReadBase, require_aware_utc
from energy.entities.tables import (
    BatchManifestRecord,
    ConsumerRecord,
    DeviceCommandRecord,
    ExtractionJobRecord,
    GridTopologyRecord,
    MeterAssetRecord,
    MeterEventRecord,
    MeterHesBindingRecord,
    PremiseRecord,
    ServiceOrderRecord,
    ServicePointRecord,
    WorkOrderRecord,
)


class _CatalogEntityKey(StrEnum):
    """Canonical Data Explorer entity keys used for catalog counts and orphan integrity checks."""

    CONSUMERS = "consumers"
    PREMISES = "premises"
    SERVICE_POINTS = "service_points"
    METER_ASSETS = "meter_assets"
    METER_HES_BINDINGS = "meter_hes_bindings"
    GRID_TOPOLOGY = "grid_topology"
    SERVICE_ORDERS = "service_orders"
    WORK_ORDERS = "work_orders"
    METER_EVENTS = "meter_events"
    DEVICE_COMMANDS = "device_commands"
    INTERVAL_READINGS = "interval_readings"


class _OrphanCheckKey(StrEnum):
    """Stable identifiers for business-key referential integrity checks."""

    METER_ASSETS_MISSING_SERVICE_POINT = "meter_assets_missing_service_point"
    METER_ASSETS_MISSING_HES_BINDING = "meter_assets_missing_hes_binding"
    SERVICE_POINTS_MISSING_PREMISE = "service_points_missing_premise"
    SERVICE_POINTS_MISSING_CONSUMER = "service_points_missing_consumer"
    GRID_TOPOLOGY_MISSING_SERVICE_POINT = "grid_topology_missing_service_point"


_ACTIVE_HES_REQUIRED_LIFECYCLE_STATUSES: tuple[str, ...] = (
    MeterLifecycleStatus.INSTALLED.value,
    MeterLifecycleStatus.ENERGIZED.value,
    MeterLifecycleStatus.DISCONNECTED.value,
)


class _OpsMetricsQualityMixin(_OpsReadBase):
    """Aggregate health metrics, catalog counts, and referential orphan checks."""

    async def get_24h_energy_health_metrics(
        self, *, since_utc: datetime
    ) -> EnergyHealthMetricsSnapshot:
        safe_since = require_aware_utc(since_utc, field_name="since_utc")
        if safe_since is None:
            raise ValueError("since_utc is required")

        batch_stmt = select(
            func.coalesce(func.sum(BatchManifestRecord.raw_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.valid_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.quarantined_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.duplicate_row_count), 0),
        ).where(BatchManifestRecord.received_at_utc >= safe_since)
        raw_rows, valid_rows, quarantined_rows, duplicate_rows = (
            await self._session.execute(batch_stmt)
        ).one()

        active_jobs_stmt = select(func.count(ExtractionJobRecord.id)).where(
            ExtractionJobRecord.status == ExtractionJobStatus.RUNNING.value
        )
        active_jobs = int((await self._session.execute(active_jobs_stmt)).scalar_one())

        # Indexed scan over active (non-RESOLVED) meter_events using PostgreSQL FILTER aggregates.
        active_statuses = (
            MeterEventStatus.OPEN.value,
            MeterEventStatus.ESCALATING.value,
            MeterEventStatus.ESCALATED.value,
        )
        open_statuses = (MeterEventStatus.OPEN.value, MeterEventStatus.ESCALATING.value)
        events_stmt = select(
            func.count(MeterEventRecord.id).filter(MeterEventRecord.status.in_(open_statuses)),
            func.count(MeterEventRecord.id).filter(
                MeterEventRecord.status == MeterEventStatus.ESCALATED.value
            ),
            func.count(MeterEventRecord.id).filter(
                MeterEventRecord.status.in_(open_statuses),
                MeterEventRecord.event_category == MeterEventCategory.OUTAGE.value,
            ),
        ).where(MeterEventRecord.status.in_(active_statuses))
        open_events_raw, escalated_events_raw, open_outages_raw = (
            await self._session.execute(events_stmt)
        ).one()

        outage_24h_stmt = select(
            func.count(MeterEventRecord.id).filter(MeterEventRecord.detected_at_utc >= safe_since),
            func.count(MeterEventRecord.id).filter(MeterEventRecord.escalated_at_utc >= safe_since),
        ).where(
            MeterEventRecord.event_category == MeterEventCategory.OUTAGE.value,
            or_(
                MeterEventRecord.detected_at_utc >= safe_since,
                MeterEventRecord.escalated_at_utc >= safe_since,
            ),
        )
        outages_24h_raw, escalated_outages_24h_raw = (
            await self._session.execute(outage_24h_stmt)
        ).one()

        return EnergyHealthMetricsSnapshot(
            raw_rows_24h=int(raw_rows),
            valid_rows_24h=int(valid_rows),
            quarantined_rows_24h=int(quarantined_rows),
            duplicate_rows_24h=int(duplicate_rows),
            active_extraction_jobs=active_jobs,
            open_meter_events=int(open_events_raw),
            escalated_meter_events=int(escalated_events_raw),
            open_outage_events=int(open_outages_raw),
            escalated_outage_events_24h=int(escalated_outages_24h_raw),
            outage_events_24h=int(outages_24h_raw),
        )

    async def sum_silver_interval_rows(self) -> int:
        """Return total normalized interval row count across all Silver Parquet batches."""
        stmt = select(func.coalesce(func.sum(BatchManifestRecord.valid_row_count), 0)).where(
            BatchManifestRecord.silver_uri.is_not(None)
        )
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_entity_catalog_counts(self) -> dict[str, int]:
        """Return exact row counts for all canonical Data Explorer entities in one SQL round-trip."""
        stmt = select(
            select(func.count(ConsumerRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.CONSUMERS.value),
            select(func.count(PremiseRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.PREMISES.value),
            select(func.count(ServicePointRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.SERVICE_POINTS.value),
            select(func.count(MeterAssetRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.METER_ASSETS.value),
            select(func.count(MeterHesBindingRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.METER_HES_BINDINGS.value),
            select(func.count(GridTopologyRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.GRID_TOPOLOGY.value),
            select(func.count(ServiceOrderRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.SERVICE_ORDERS.value),
            select(func.count(WorkOrderRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.WORK_ORDERS.value),
            select(func.count(MeterEventRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.METER_EVENTS.value),
            select(func.count(DeviceCommandRecord.id))
            .scalar_subquery()
            .label(_CatalogEntityKey.DEVICE_COMMANDS.value),
            select(func.coalesce(func.sum(BatchManifestRecord.valid_row_count), 0))
            .where(BatchManifestRecord.silver_uri.is_not(None))
            .scalar_subquery()
            .label(_CatalogEntityKey.INTERVAL_READINGS.value),
        )
        row = (await self._session.execute(stmt)).mappings().one()
        return {str(key): int(val) for key, val in row.items()}

    async def _run_orphan_check(
        self,
        *,
        check_key: _OrphanCheckKey,
        label: str,
        source_entity_key: _CatalogEntityKey,
        target_entity_key: _CatalogEntityKey,
        key_column: SQLColumnExpression[str],
        missing_predicate: ColumnElement[bool],
    ) -> OrphanCheckSummary:
        # Count key_column explicitly so its table stays anchored in the outer FROM clause
        # and EXISTS(...) predicates correlate against it rather than uncorrelating both tables.
        count_stmt = select(func.count(key_column)).where(missing_predicate)
        orphan_count = int((await self._session.execute(count_stmt)).scalar_one())
        if orphan_count == 0:
            return OrphanCheckSummary(
                check_key=check_key.value,
                label=label,
                source_entity_key=source_entity_key.value,
                target_entity_key=target_entity_key.value,
                orphan_count=0,
                sample_keys=(),
            )
        sample_stmt = (
            select(key_column).where(missing_predicate).order_by(key_column.asc()).limit(25)
        )
        samples = tuple(
            str(val) for val in (await self._session.execute(sample_stmt)).scalars().all() if val
        )
        return OrphanCheckSummary(
            check_key=check_key.value,
            label=label,
            source_entity_key=source_entity_key.value,
            target_entity_key=target_entity_key.value,
            orphan_count=orphan_count,
            sample_keys=samples,
        )

    async def get_orphan_quality_checks(self) -> tuple[OrphanCheckSummary, ...]:
        """Compute non-blocking business-key referential checks across canonical entities."""
        checks = (
            await self._run_orphan_check(
                check_key=_OrphanCheckKey.METER_ASSETS_MISSING_SERVICE_POINT,
                label="Meter Assets referencing un-synced Service Points",
                source_entity_key=_CatalogEntityKey.METER_ASSETS,
                target_entity_key=_CatalogEntityKey.SERVICE_POINTS,
                key_column=MeterAssetRecord.meter_serial,
                missing_predicate=(
                    (MeterAssetRecord.is_current.is_(True))
                    & (MeterAssetRecord.service_point_code.is_not(None))
                    & ~exists().where(
                        ServicePointRecord.service_point_code == MeterAssetRecord.service_point_code
                    )
                ),
            ),
            await self._run_orphan_check(
                check_key=_OrphanCheckKey.METER_ASSETS_MISSING_HES_BINDING,
                label="Active Meter Assets without a Head-End System routing binding",
                source_entity_key=_CatalogEntityKey.METER_ASSETS,
                target_entity_key=_CatalogEntityKey.METER_HES_BINDINGS,
                key_column=MeterAssetRecord.meter_serial,
                missing_predicate=(
                    (MeterAssetRecord.is_current.is_(True))
                    & (
                        MeterAssetRecord.lifecycle_status.in_(
                            _ACTIVE_HES_REQUIRED_LIFECYCLE_STATUSES
                        )
                    )
                    & ~exists().where(
                        MeterHesBindingRecord.meter_serial == MeterAssetRecord.meter_serial
                    )
                ),
            ),
            await self._run_orphan_check(
                check_key=_OrphanCheckKey.SERVICE_POINTS_MISSING_PREMISE,
                label="Service Points referencing un-synced Premises",
                source_entity_key=_CatalogEntityKey.SERVICE_POINTS,
                target_entity_key=_CatalogEntityKey.PREMISES,
                key_column=ServicePointRecord.service_point_code,
                missing_predicate=(
                    (ServicePointRecord.premise_code.is_not(None))
                    & ~exists().where(PremiseRecord.premise_code == ServicePointRecord.premise_code)
                ),
            ),
            await self._run_orphan_check(
                check_key=_OrphanCheckKey.SERVICE_POINTS_MISSING_CONSUMER,
                label="Service Points referencing un-synced Consumer accounts",
                source_entity_key=_CatalogEntityKey.SERVICE_POINTS,
                target_entity_key=_CatalogEntityKey.CONSUMERS,
                key_column=ServicePointRecord.service_point_code,
                missing_predicate=(
                    (ServicePointRecord.account_number.is_not(None))
                    & ~exists().where(
                        ConsumerRecord.account_number == ServicePointRecord.account_number
                    )
                ),
            ),
            await self._run_orphan_check(
                check_key=_OrphanCheckKey.GRID_TOPOLOGY_MISSING_SERVICE_POINT,
                label="Grid Topology records referencing un-synced Service Points",
                source_entity_key=_CatalogEntityKey.GRID_TOPOLOGY,
                target_entity_key=_CatalogEntityKey.SERVICE_POINTS,
                key_column=GridTopologyRecord.service_point_code,
                missing_predicate=~exists().where(
                    ServicePointRecord.service_point_code == GridTopologyRecord.service_point_code
                ),
            ),
        )
        return checks
