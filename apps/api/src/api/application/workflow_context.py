"""Co-located CQRS use case resolving workflow pipeline context via PlatformOpsStore + plugin enricher."""

from __future__ import annotations

from dataclasses import dataclass, replace

from http_api import (
    PlatformOpsStorePort,
    WorkflowPipelineContext,
    WorkflowPipelineEnricherPort,
    extract_workflow_correlation_id,
)


@dataclass(frozen=True)
class GetWorkflowPipelineContextQuery:
    """Co-located query DTO resolving inbound, delivery, and record context for a workflow run."""

    workflow_id: str
    workflow_type: str


class GetWorkflowPipelineContextUseCase:
    """Composes plugin-unaware PlatformOpsStorePort with optional WorkflowPipelineEnricherPort."""

    def __init__(
        self,
        *,
        platform_ops_store: PlatformOpsStorePort,
        enricher: WorkflowPipelineEnricherPort | None = None,
    ) -> None:
        self._platform_ops_store = platform_ops_store
        self._enricher = enricher

    async def execute(self, query: GetWorkflowPipelineContextQuery) -> WorkflowPipelineContext:
        clean_wf = query.workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        corr_id = extract_workflow_correlation_id(clean_wf)

        if self._enricher is not None:
            enriched = await self._enricher.resolve_workflow_context(
                workflow_id=clean_wf,
                workflow_type=query.workflow_type,
                correlation_id=corr_id,
            )
            if enriched is not None:
                return enriched

        base = await self._platform_ops_store.get_platform_workflow_context(
            workflow_id=clean_wf,
            workflow_type=query.workflow_type,
        )
        if self._enricher is None or base.batch_records:
            return base

        records = self._enricher.extract_batch_records(
            deliveries=base.deliveries,
            raw_event=base.raw_event,
            workflow_type=query.workflow_type,
        )
        if not records:
            return base
        return replace(base, batch_records=records)
