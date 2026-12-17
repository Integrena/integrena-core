"""Declarative PipelineGraphSpec catalog adapter enriched with 24h operational metrics."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta

from api.ports import (
    OpsStorePort,
    PipelineCatalogPort,
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
)
from connections import (
    PipelineGraphSpec,
)


class DeclarativePipelineCatalogAdapter(PipelineCatalogPort):
    """Serves declarative PipelineGraphSpec definitions enriched with live 24h DB counters."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        specs: Sequence[PipelineGraphSpec] = (),
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._specs = tuple(specs)
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]:
        if not self._specs:
            return ()
        since_utc = self._clock() - timedelta(hours=24)
        metrics = await self._ops_store.get_24h_health_metrics(since_utc=since_utc)
        results: list[PipelineWithLiveMetricsDto] = []
        for spec in self._specs:
            if spec.pipeline_id == "ami_interval_ingest":
                stage_metrics: tuple[PipelineStageStatusDto, ...] = (
                    PipelineStageStatusDto(stage_id="bronze", processed_24h=metrics.raw_rows_24h),
                    PipelineStageStatusDto(
                        stage_id="pre_vee",
                        processed_24h=metrics.valid_rows_24h,
                        failed_24h=metrics.quarantined_rows_24h,
                    ),
                    PipelineStageStatusDto(stage_id="silver", processed_24h=metrics.valid_rows_24h),
                    PipelineStageStatusDto(
                        stage_id="egress",
                        failed_24h=metrics.failed_deliveries_24h,
                    ),
                )
            elif spec.pipeline_id == "mdm_scheduled_extraction":
                stage_metrics = (
                    PipelineStageStatusDto(
                        stage_id="hes_slices",
                        lag_count=metrics.active_extraction_jobs,
                    ),
                    PipelineStageStatusDto(
                        stage_id="mdm_deliver",
                        failed_24h=metrics.failed_deliveries_24h,
                    ),
                )
            elif spec.pipeline_id == "outage_feeder_escalation":
                stage_metrics = (
                    PipelineStageStatusDto(
                        stage_id="last_gasp",
                        processed_24h=metrics.outage_events_24h,
                    ),
                    PipelineStageStatusDto(
                        stage_id="feeder_group",
                        lag_count=metrics.open_outage_events,
                    ),
                    PipelineStageStatusDto(
                        stage_id="oms_publish",
                        processed_24h=metrics.escalated_outage_events_24h,
                    ),
                )
            else:
                stage_metrics = ()
            results.append(PipelineWithLiveMetricsDto(spec=spec, stage_metrics=stage_metrics))
        return tuple(results)
