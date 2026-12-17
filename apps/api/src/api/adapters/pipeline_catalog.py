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
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)


def default_utility_pipeline_specs() -> tuple[PipelineGraphSpec, ...]:
    """Return the canonical read-only 4-stage Utility Cell integration pipeline topologies."""
    return (
        PipelineGraphSpec(
            pipeline_id="ami_interval_ingest",
            name="AMI Interval Ingest & Pre-VEE",
            stages=(
                PipelineStageNode(stage_id="bronze", label="Bronze Raw Landing", kind="INGEST"),
                PipelineStageNode(
                    stage_id="pre_vee", label="Pre-VEE & OBIS Normalize", kind="TRANSFORM"
                ),
                PipelineStageNode(stage_id="silver", label="Silver Iceberg & Parquet", kind="SINK"),
                PipelineStageNode(
                    stage_id="egress", label="MDM / SAP Delivery Ledger", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="bronze", target_stage_id="pre_vee"),
                PipelineEdge(source_stage_id="pre_vee", target_stage_id="silver"),
                PipelineEdge(source_stage_id="silver", target_stage_id="egress"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="mdm_scheduled_extraction",
            name="MDM Scheduled Multi-HES Extraction",
            stages=(
                PipelineStageNode(
                    stage_id="extract_cmd", label="MDM Extract Command", kind="TRIGGER"
                ),
                PipelineStageNode(
                    stage_id="hes_slices", label="Parallel HES Slices", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="mdm_deliver", label="MDM Two-Phase Delivery", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="extract_cmd", target_stage_id="hes_slices"),
                PipelineEdge(source_stage_id="hes_slices", target_stage_id="mdm_deliver"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="outage_feeder_escalation",
            name="Outage Feeder Escalation",
            stages=(
                PipelineStageNode(
                    stage_id="last_gasp", label="HES Last-Gasp Events", kind="INGEST"
                ),
                PipelineStageNode(
                    stage_id="feeder_group", label="Feeder / Transformer Lease", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="oms_publish", label="OMS Outage Publication", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="last_gasp", target_stage_id="feeder_group"),
                PipelineEdge(source_stage_id="feeder_group", target_stage_id="oms_publish"),
            ),
        ),
    )


class DeclarativePipelineCatalogAdapter(PipelineCatalogPort):
    """Serves declarative PipelineGraphSpec definitions enriched with live 24h DB counters."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        specs: Sequence[PipelineGraphSpec] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._specs = tuple(specs) if specs is not None else default_utility_pipeline_specs()
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]:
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
