"""Static pipeline graph manifest surfaced in the Integrena Web UI."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineStageNode:
    """Single stage in a utility data pipeline graph."""

    stage_id: str
    label: str
    kind: str


@dataclass(frozen=True)
class PipelineEdge:
    """Directed edge between two stages in a PipelineGraphSpec."""

    source_stage_id: str
    target_stage_id: str


@dataclass(frozen=True)
class PipelineGraphSpec:
    """Declarative workflow topology exported by plain Python utility flows."""

    pipeline_id: str
    name: str
    stages: tuple[PipelineStageNode, ...]
    edges: tuple[PipelineEdge, ...] = ()
