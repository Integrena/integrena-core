"""Fail-closed multi-plugin composite adapters for Layer-1 HTTP API extension seams."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from types import MappingProxyType

from audit import RawEventAudit
from connections import PipelineGraphSpec
from delivery_ledger import DeliveryLedgerEntry
from http_api.extension_ports import (
    CommandCorrelationResolverPort,
    CommandSignalTarget,
    DeliveryWorkflowIdResolverPort,
    PipelineMetricsProviderPort,
    WorkflowPipelineEnricherPort,
    WorkflowRunPresentation,
    WorkflowRunPresentationResolverPort,
)
from http_api.ports import (
    PipelineStageStatusDto,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
)
from seedwork import DomainError, JsonDict, Result
from temporal import WorkflowExecutionSummary


class CompositeCommandCorrelationResolver(CommandCorrelationResolverPort):
    """Delegates webhook signal correlation across enabled solution plugins."""

    def __init__(self, resolvers: Sequence[CommandCorrelationResolverPort]) -> None:
        self._resolvers = tuple(resolvers)

    async def resolve_signal_targets(
        self,
        *,
        endpoint_slug: str,
        bound_connection_id: str | None,
        bound_vendor: str | None,
        signal_name: str,
        correlation_value: str,
    ) -> CommandSignalTarget:
        workflow_ids: list[str] = []
        matched_command_id: str | None = None
        for resolver in self._resolvers:
            target = await resolver.resolve_signal_targets(
                endpoint_slug=endpoint_slug,
                bound_connection_id=bound_connection_id,
                bound_vendor=bound_vendor,
                signal_name=signal_name,
                correlation_value=correlation_value,
            )
            for wf_id in target.workflow_ids:
                if wf_id not in workflow_ids:
                    workflow_ids.append(wf_id)
            if target.matched_command_id is not None:
                if (
                    matched_command_id is not None
                    and matched_command_id != target.matched_command_id
                ):
                    raise ValueError(
                        f"Conflicting matched_command_id values resolved for correlation "
                        f"'{correlation_value}': '{matched_command_id}' vs "
                        f"'{target.matched_command_id}'."
                    )
                matched_command_id = target.matched_command_id
        return CommandSignalTarget(
            workflow_ids=tuple(workflow_ids),
            matched_command_id=matched_command_id,
        )

    async def record_late_callback(
        self,
        *,
        matched_command_id: str,
        raw_event_id: str,
        correlation_id: str,
        received_at_utc: datetime,
        bronze_uri: str | None,
        parsed_payload: JsonDict | None,
    ) -> Result[bool, DomainError]:
        for resolver in self._resolvers:
            res = await resolver.record_late_callback(
                matched_command_id=matched_command_id,
                raw_event_id=raw_event_id,
                correlation_id=correlation_id,
                received_at_utc=received_at_utc,
                bronze_uri=bronze_uri,
                parsed_payload=parsed_payload,
            )
            if res.is_err:
                return res
            if res.unwrap():
                return Result.ok(True)
        return Result.ok(False)


class CompositePipelineMetricsProvider(PipelineMetricsProviderPort):
    """Merges pipeline stage metrics across plugins with fail-closed pipeline_id conflict checks."""

    def __init__(self, providers: Sequence[PipelineMetricsProviderPort]) -> None:
        self._providers = tuple(providers)

    async def compute_stage_metrics(
        self,
        specs: Sequence[PipelineGraphSpec],
        *,
        since_utc: datetime,
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
        merged: dict[str, tuple[PipelineStageStatusDto, ...]] = {}
        for provider in self._providers:
            partial = await provider.compute_stage_metrics(specs, since_utc=since_utc)
            for pipeline_id, stage_metrics in partial.items():
                if pipeline_id in merged:
                    raise ValueError(
                        f"Multiple pipeline metrics providers emitted metrics for "
                        f"pipeline_id '{pipeline_id}'."
                    )
                merged[pipeline_id] = tuple(stage_metrics)
        return MappingProxyType(merged)


class CompositeDeliveryWorkflowIdResolver(DeliveryWorkflowIdResolverPort):
    """Delegates delivery workflow ID derivation across plugins with fail-closed conflict checks."""

    def __init__(self, resolvers: Sequence[DeliveryWorkflowIdResolverPort]) -> None:
        self._resolvers = tuple(resolvers)

    def derive_workflow_id(self, entry: DeliveryLedgerEntry) -> str | None:
        matches: list[str] = []
        for resolver in self._resolvers:
            wf_id = resolver.derive_workflow_id(entry)
            if wf_id is not None and wf_id.strip():
                clean = wf_id.strip()
                if clean not in matches:
                    matches.append(clean)
        if len(matches) > 1:
            raise ValueError(
                f"Conflicting workflow IDs derived for delivery '{entry.id}': {matches}."
            )
        return matches[0] if matches else None


class CompositeWorkflowPipelineEnricher(WorkflowPipelineEnricherPort):
    """Delegates workflow pipeline enrichment across enabled solution plugins."""

    def __init__(self, enrichers: Sequence[WorkflowPipelineEnricherPort]) -> None:
        self._enrichers = tuple(enrichers)

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        correlation_id: str | None,
    ) -> WorkflowPipelineContext | None:
        for enricher in self._enrichers:
            ctx = await enricher.resolve_workflow_context(
                workflow_id=workflow_id,
                workflow_type=workflow_type,
                correlation_id=correlation_id,
            )
            if ctx is not None:
                return ctx
        return None

    def extract_batch_records(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry],
        raw_event: RawEventAudit | None,
        workflow_type: str,
    ) -> tuple[WorkflowPipelineBatchRecord, ...]:
        records: list[WorkflowPipelineBatchRecord] = []
        for enricher in self._enrichers:
            records.extend(
                enricher.extract_batch_records(
                    deliveries=deliveries,
                    raw_event=raw_event,
                    workflow_type=workflow_type,
                )
            )
        return tuple(records)


class CompositeWorkflowRunPresentationResolver(WorkflowRunPresentationResolverPort):
    """Delegates workflow run presentation resolution across enabled solution plugins."""

    def __init__(self, resolvers: Sequence[WorkflowRunPresentationResolverPort]) -> None:
        self._resolvers = tuple(resolvers)

    def resolve_workflow_presentation(
        self,
        summary: WorkflowExecutionSummary,
    ) -> WorkflowRunPresentation | None:
        for resolver in self._resolvers:
            resolved = resolver.resolve_workflow_presentation(summary)
            if resolved is not None:
                return resolved
        return None
