"""Energy-vertical 24h pipeline stage metrics provider."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime
from functools import partial
from types import MappingProxyType

from connections import PipelineGraphSpec
from database import SessionProviderPort
from delivery_ledger import DeliveryStatus, SqlAlchemyDeliveryLedgerRepository
from energy.entities.models import OpsHealthMetricsSnapshot
from energy.entities.repositories import SqlAlchemyOpsReadRepository
from http_api import PipelineMetricsProviderPort, PipelineStageStatusDto


def _ami_interval_stages(
    metrics: OpsHealthMetricsSnapshot,
) -> tuple[PipelineStageStatusDto, ...]:
    return (
        PipelineStageStatusDto(stage_id="bronze", processed_24h=metrics.raw_rows_24h),
        PipelineStageStatusDto(
            stage_id="pre_vee",
            processed_24h=metrics.valid_rows_24h,
            failed_24h=metrics.quarantined_rows_24h,
        ),
        PipelineStageStatusDto(stage_id="silver", processed_24h=metrics.valid_rows_24h),
        PipelineStageStatusDto(stage_id="egress", failed_24h=metrics.failed_deliveries_24h),
    )


def _mdm_extraction_stages(
    metrics: OpsHealthMetricsSnapshot,
) -> tuple[PipelineStageStatusDto, ...]:
    return (
        PipelineStageStatusDto(stage_id="hes_slices", lag_count=metrics.active_extraction_jobs),
        PipelineStageStatusDto(stage_id="mdm_deliver", failed_24h=metrics.failed_deliveries_24h),
    )


def _outage_escalation_stages(
    metrics: OpsHealthMetricsSnapshot,
) -> tuple[PipelineStageStatusDto, ...]:
    return (
        PipelineStageStatusDto(stage_id="last_gasp", processed_24h=metrics.outage_events_24h),
        PipelineStageStatusDto(stage_id="feeder_group", lag_count=metrics.open_outage_events),
        PipelineStageStatusDto(
            stage_id="oms_publish",
            processed_24h=metrics.escalated_outage_events_24h,
        ),
    )


type _StageBuilder = Callable[[OpsHealthMetricsSnapshot], tuple[PipelineStageStatusDto, ...]]

_ENERGY_PIPELINE_STAGE_BUILDERS: Mapping[str, _StageBuilder] = MappingProxyType(
    {
        "ami_interval_ingest": _ami_interval_stages,
        "mdm_scheduled_extraction": _mdm_extraction_stages,
        "outage_feeder_escalation": _outage_escalation_stages,
    }
)


async def _load_energy_metrics_from_db(
    db_provider: SessionProviderPort,
    since_utc: datetime,
) -> OpsHealthMetricsSnapshot:
    async with db_provider.read_only_snapshot_session() as session:
        energy = await SqlAlchemyOpsReadRepository(session).get_24h_energy_health_metrics(
            since_utc=since_utc
        )
        failed_deliveries = await SqlAlchemyDeliveryLedgerRepository(session).count_deliveries(
            status=DeliveryStatus.FAILED,
            from_utc=since_utc,
        )
        return OpsHealthMetricsSnapshot(
            raw_rows_24h=energy.raw_rows_24h,
            valid_rows_24h=energy.valid_rows_24h,
            quarantined_rows_24h=energy.quarantined_rows_24h,
            duplicate_rows_24h=energy.duplicate_rows_24h,
            active_extraction_jobs=energy.active_extraction_jobs,
            open_meter_events=energy.open_meter_events,
            escalated_meter_events=energy.escalated_meter_events,
            failed_deliveries_24h=failed_deliveries,
            open_outage_events=energy.open_outage_events,
            escalated_outage_events_24h=energy.escalated_outage_events_24h,
            outage_events_24h=energy.outage_events_24h,
        )


class EnergyPipelineMetricsProvider(PipelineMetricsProviderPort):
    """Computes live 24h stage counters for Energy declarative integration pipelines."""

    def __init__(
        self,
        *,
        db_provider: SessionProviderPort | None = None,
        metrics_reader: Callable[[datetime], Awaitable[OpsHealthMetricsSnapshot]] | None = None,
    ) -> None:
        if (db_provider is None) == (metrics_reader is None):
            raise ValueError(
                "EnergyPipelineMetricsProvider requires exactly one of "
                "db_provider or metrics_reader."
            )
        if metrics_reader is not None:
            self._metrics_reader: Callable[[datetime], Awaitable[OpsHealthMetricsSnapshot]] = (
                metrics_reader
            )
        else:
            if db_provider is None:
                raise ValueError("db_provider must not be None.")
            self._metrics_reader = partial(_load_energy_metrics_from_db, db_provider)

    async def compute_stage_metrics(
        self,
        specs: Sequence[PipelineGraphSpec],
        *,
        since_utc: datetime,
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
        matching_specs = [
            spec for spec in specs if spec.pipeline_id in _ENERGY_PIPELINE_STAGE_BUILDERS
        ]
        if not matching_specs:
            return MappingProxyType({})
        metrics = await self._metrics_reader(since_utc)
        return MappingProxyType(
            {
                spec.pipeline_id: _ENERGY_PIPELINE_STAGE_BUILDERS[spec.pipeline_id](metrics)
                for spec in matching_specs
            }
        )
