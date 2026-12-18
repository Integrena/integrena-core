"""Declarative PipelineGraphSpec catalog adapter enriched via plugin PipelineMetricsProviderPort."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta

from connections import PipelineGraphSpec
from http_api import (
    PipelineCatalogPort,
    PipelineMetricsProviderPort,
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
)


class DeclarativePipelineCatalogAdapter(PipelineCatalogPort):
    """Serves declarative PipelineGraphSpec definitions enriched with plugin stage metrics."""

    def __init__(
        self,
        *,
        specs: Sequence[PipelineGraphSpec] = (),
        metrics_provider: PipelineMetricsProviderPort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._specs = tuple(specs)
        self._metrics_provider = metrics_provider
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    async def list_pipelines(self) -> tuple[PipelineWithLiveMetricsDto, ...]:
        if not self._specs:
            return ()
        stage_map: Mapping[str, tuple[PipelineStageStatusDto, ...]] = {}
        if self._metrics_provider is not None:
            since_utc = self._clock() - timedelta(hours=24)
            stage_map = await self._metrics_provider.compute_stage_metrics(
                self._specs,
                since_utc=since_utc,
            )
        return tuple(
            PipelineWithLiveMetricsDto(
                spec=spec,
                stage_metrics=tuple(stage_map.get(spec.pipeline_id, ())),
            )
            for spec in self._specs
        )
