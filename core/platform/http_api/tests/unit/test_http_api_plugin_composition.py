"""Zero-mock unit tests for ApiModuleExtensions fail-closed composition."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import pytest

from connections import PipelineGraphSpec, PipelineStageNode
from http_api import (
    ApiModuleExtensions,
    PipelineStageStatusDto,
    compose_api_module_extensions,
)
from replay import ReplayPreviewResponseDTO, ReplayStage
from seedwork import DomainError, JsonDict, Result


class _StubReplayProcessor:
    def __init__(self, stage: ReplayStage) -> None:
        self.stage = stage

    async def preview_replay(
        self,
        target_id: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        _ = (target_id, modified_payload)
        raise NotImplementedError

    async def replay_stage(
        self,
        target_id: str,
        new_trace_id: str,
        parent_trace_id: str,
        *,
        actor: str,
        reason: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[bool, DomainError]:
        _ = (target_id, new_trace_id, parent_trace_id, actor, reason, modified_payload)
        raise NotImplementedError


class _StubMetricsProvider:
    def __init__(self, pipeline_id: str) -> None:
        self._pipeline_id = pipeline_id

    async def compute_stage_metrics(
        self,
        specs: Sequence[PipelineGraphSpec],
        *,
        since_utc: datetime,
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
        _ = (specs, since_utc)
        return {self._pipeline_id: (PipelineStageStatusDto(stage_id="in", processed_24h=7),)}


@pytest.mark.unit
def test_compose_extensions_fails_closed_on_duplicate_replay_stage() -> None:
    ext_a = ApiModuleExtensions(
        replay_processors=(_StubReplayProcessor(ReplayStage.STAGE_3_SILVER_EGRESS),)
    )
    ext_b = ApiModuleExtensions(
        replay_processors=(_StubReplayProcessor(ReplayStage.STAGE_3_SILVER_EGRESS),)
    )
    with pytest.raises(ValueError, match="Duplicate replay processor"):
        compose_api_module_extensions([("alpha", ext_a), ("beta", ext_b)])


@pytest.mark.unit
def test_compose_extensions_fails_closed_on_duplicate_module_state_key() -> None:
    ext_a = ApiModuleExtensions(module_state={"shared": object()})
    ext_b = ApiModuleExtensions(module_state={"SHARED": object()})
    with pytest.raises(ValueError, match="Duplicate module_state key 'shared'"):
        compose_api_module_extensions([("alpha", ext_a), ("beta", ext_b)])


@pytest.mark.unit
def test_compose_extensions_rejects_duplicate_module_name() -> None:
    with pytest.raises(ValueError, match="Duplicate ApiModuleExtensions"):
        compose_api_module_extensions(
            [("alpha", ApiModuleExtensions()), ("ALPHA", ApiModuleExtensions())]
        )


@pytest.mark.unit
async def test_composite_pipeline_metrics_provider_rejects_duplicate_pipeline_id() -> None:
    composed = compose_api_module_extensions(
        [
            ("alpha", ApiModuleExtensions(pipeline_metrics_provider=_StubMetricsProvider("p1"))),
            ("beta", ApiModuleExtensions(pipeline_metrics_provider=_StubMetricsProvider("p1"))),
        ]
    )
    assert composed.pipeline_metrics_provider is not None
    spec = PipelineGraphSpec(
        pipeline_id="p1",
        name="P1",
        stages=(PipelineStageNode(stage_id="in", label="In", kind="INGEST"),),
    )
    with pytest.raises(ValueError, match="emitted metrics for pipeline_id 'p1'"):
        await composed.pipeline_metrics_provider.compute_stage_metrics(
            (spec,), since_utc=datetime.now(UTC)
        )
