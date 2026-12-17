"""Unit tests for Layer-1 http_api multi-plugin composite extension resolvers."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from http_api import (
    CommandSignalTarget,
    CompositeCommandCorrelationResolver,
    CompositeDeliveryWorkflowIdResolver,
    CompositeWorkflowPipelineEnricher,
    CompositeWorkflowRunPresentationResolver,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    WorkflowRunPresentation,
)
from seedwork import DomainError, JsonDict, Result, TransientError
from temporal import WorkflowCategory, WorkflowExecutionStatus, WorkflowExecutionSummary


class _StubCommandResolver:
    def __init__(
        self,
        target: CommandSignalTarget,
        *,
        late_result: Result[bool, DomainError] | None = None,
    ) -> None:
        self._target = target
        self._late_result = late_result if late_result is not None else Result.ok(False)
        self.late_calls = 0

    async def resolve_signal_targets(
        self,
        *,
        endpoint_slug: str,
        bound_connection_id: str | None,
        bound_vendor: str | None,
        signal_name: str,
        correlation_value: str,
    ) -> CommandSignalTarget:
        _ = (endpoint_slug, bound_connection_id, bound_vendor, signal_name, correlation_value)
        return self._target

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
        _ = (
            matched_command_id,
            raw_event_id,
            correlation_id,
            received_at_utc,
            bronze_uri,
            parsed_payload,
        )
        self.late_calls += 1
        return self._late_result


class _StubDeliveryResolver:
    def __init__(self, workflow_id: str | None) -> None:
        self._workflow_id = workflow_id

    def derive_workflow_id(self, entry: DeliveryLedgerEntry) -> str | None:
        _ = entry
        return self._workflow_id


class _StubEnricher:
    def __init__(
        self,
        ctx: WorkflowPipelineContext | None,
        records: tuple[WorkflowPipelineBatchRecord, ...] = (),
    ) -> None:
        self._ctx = ctx
        self._records = records

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        correlation_id: str | None,
    ) -> WorkflowPipelineContext | None:
        _ = (workflow_id, workflow_type, correlation_id)
        return self._ctx

    def extract_batch_records(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry],
        raw_event: RawEventAudit | None,
        workflow_type: str,
    ) -> tuple[WorkflowPipelineBatchRecord, ...]:
        _ = (deliveries, raw_event, workflow_type)
        return self._records


class _StubPresentationResolver:
    def __init__(self, pres: WorkflowRunPresentation | None) -> None:
        self._pres = pres

    def resolve_workflow_presentation(
        self, summary: WorkflowExecutionSummary
    ) -> WorkflowRunPresentation | None:
        _ = summary
        return self._pres


def _sample_delivery() -> DeliveryLedgerEntry:
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    return DeliveryLedgerEntry(
        id="ig_dlv_1",
        idempotency_key="idem-1",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type="EVENT",
        source_ref_id="ev-1",
        correlation_id="corr-1",
        status=DeliveryStatus.DELIVERED,
        payload_sha256="a" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
    )


@pytest.mark.unit
async def test_composite_command_resolver_merges_unique_workflows() -> None:
    r1 = _StubCommandResolver(
        CommandSignalTarget(workflow_ids=("wf-1", "wf-2"), matched_command_id="cmd-1")
    )
    r2 = _StubCommandResolver(CommandSignalTarget(workflow_ids=("wf-2", "wf-3")))
    composite = CompositeCommandCorrelationResolver((r1, r2))
    target = await composite.resolve_signal_targets(
        endpoint_slug="ep",
        bound_connection_id=None,
        bound_vendor=None,
        signal_name="ack",
        correlation_value="corr-1",
    )
    assert target.workflow_ids == ("wf-1", "wf-2", "wf-3")
    assert target.matched_command_id == "cmd-1"


@pytest.mark.unit
async def test_composite_command_resolver_fails_closed_on_conflicting_command_id() -> None:
    r1 = _StubCommandResolver(CommandSignalTarget(matched_command_id="cmd-1"))
    r2 = _StubCommandResolver(CommandSignalTarget(matched_command_id="cmd-2"))
    composite = CompositeCommandCorrelationResolver((r1, r2))
    with pytest.raises(ValueError, match="Conflicting matched_command_id"):
        await composite.resolve_signal_targets(
            endpoint_slug="ep",
            bound_connection_id=None,
            bound_vendor=None,
            signal_name="ack",
            correlation_value="corr-1",
        )


@pytest.mark.unit
async def test_composite_command_resolver_short_circuits_late_callback() -> None:
    r1 = _StubCommandResolver(CommandSignalTarget(), late_result=Result.ok(True))
    r2 = _StubCommandResolver(CommandSignalTarget(), late_result=Result.ok(True))
    composite = CompositeCommandCorrelationResolver((r1, r2))
    res = await composite.record_late_callback(
        matched_command_id="cmd-1",
        raw_event_id="rev-1",
        correlation_id="corr-1",
        received_at_utc=datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
        bronze_uri=None,
        parsed_payload={},
    )
    assert res.is_ok and res.unwrap() is True
    assert r1.late_calls == 1
    assert r2.late_calls == 0


@pytest.mark.unit
async def test_composite_command_resolver_propagates_late_callback_error() -> None:
    err = TransientError(code="DB_DOWN", message="unavailable")
    r1 = _StubCommandResolver(CommandSignalTarget(), late_result=Result.fail(err))
    composite = CompositeCommandCorrelationResolver((r1,))
    res = await composite.record_late_callback(
        matched_command_id="cmd-1",
        raw_event_id="rev-1",
        correlation_id="corr-1",
        received_at_utc=datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
        bronze_uri=None,
        parsed_payload={},
    )
    assert res.is_err
    assert res.unwrap_err().code == "DB_DOWN"


@pytest.mark.unit
def test_composite_delivery_resolver_fails_closed_on_conflict() -> None:
    composite = CompositeDeliveryWorkflowIdResolver(
        (_StubDeliveryResolver("wf-a"), _StubDeliveryResolver("wf-b"))
    )
    with pytest.raises(ValueError, match="Conflicting workflow IDs"):
        composite.derive_workflow_id(_sample_delivery())


@pytest.mark.unit
async def test_composite_workflow_enricher_delegates_context_from_first_match() -> None:
    ctx = WorkflowPipelineContext(correlation_id="corr-1")
    rec_a = WorkflowPipelineBatchRecord(entity_key="e", record_id="1", display_key="k1")
    rec_b = WorkflowPipelineBatchRecord(entity_key="e", record_id="2", display_key="k2")
    composite = CompositeWorkflowPipelineEnricher(
        (_StubEnricher(None, (rec_a,)), _StubEnricher(ctx, (rec_b,)))
    )
    resolved = await composite.resolve_workflow_context(
        workflow_id="wf-1", workflow_type="t", correlation_id="corr-1"
    )
    assert resolved == ctx
    assert composite.extract_batch_records(deliveries=(), raw_event=None, workflow_type="t") == (
        rec_a,
        rec_b,
    )


@pytest.mark.unit
def test_composite_presentation_resolver_returns_first_match() -> None:
    summary = WorkflowExecutionSummary(
        workflow_id="wf-1",
        run_id="r-1",
        workflow_type="demo.Wf",
        status=WorkflowExecutionStatus.RUNNING,
        task_queue="default",
        start_time_utc=None,
        close_time_utc=None,
        execution_duration_ms=None,
        history_length=0,
    )
    expected = WorkflowRunPresentation(
        category=WorkflowCategory.BUSINESS,
        trigger_label="Stream",
        target_summary="topic-a",
    )
    composite = CompositeWorkflowRunPresentationResolver(
        (_StubPresentationResolver(None), _StubPresentationResolver(expected))
    )
    assert composite.resolve_workflow_presentation(summary) == expected
