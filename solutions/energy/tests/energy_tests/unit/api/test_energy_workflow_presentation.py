"""Unit tests for EnergyWorkflowRunPresentationResolver."""

from __future__ import annotations

import pytest

from energy.api.workflow_presentation import EnergyWorkflowRunPresentationResolver
from temporal import WorkflowCategory, WorkflowExecutionStatus, WorkflowExecutionSummary


def _summary(
    workflow_id: str, workflow_type: str = "energy.TestWorkflow"
) -> WorkflowExecutionSummary:
    return WorkflowExecutionSummary(
        workflow_id=workflow_id,
        run_id="run-1",
        workflow_type=workflow_type,
        status=WorkflowExecutionStatus.RUNNING,
        task_queue="default",
        start_time_utc=None,
        close_time_utc=None,
        execution_duration_ms=None,
        history_length=0,
    )


@pytest.mark.unit
def test_workflow_presentation_resolver_formats_outage_stream_prefix() -> None:
    resolver = EnergyWorkflowRunPresentationResolver()
    pres = resolver.resolve_workflow_presentation(
        _summary("stream-outage_telemetry-abcdef1234567890")
    )
    assert pres is not None
    assert pres.trigger_label == "Stream"
    assert pres.target_summary == "energy.outages.realtime · Batch abcdef1234"


@pytest.mark.unit
def test_workflow_presentation_resolver_formats_outage_escalation_prefix() -> None:
    resolver = EnergyWorkflowRunPresentationResolver()
    pres = resolver.resolve_workflow_presentation(_summary("outage-esc:FDR-NORTH-12"))
    assert pres is not None
    assert pres.trigger_label == "Scheduled"
    assert pres.target_summary == "Feeder FDR-NORTH-12"


@pytest.mark.unit
def test_workflow_presentation_resolver_formats_disconnect_stream_prefix() -> None:
    resolver = EnergyWorkflowRunPresentationResolver()
    pres = resolver.resolve_workflow_presentation(
        _summary("cmd-remote_disconnect_commands-1234567890abcd")
    )
    assert pres is not None
    assert pres.trigger_label == "Stream"
    assert pres.target_summary == "energy.commands.inbound · Batch 1234567890"


@pytest.mark.unit
def test_workflow_presentation_resolver_formats_mdm_extract_prefix() -> None:
    resolver = EnergyWorkflowRunPresentationResolver()
    pres = resolver.resolve_workflow_presentation(_summary("mdm-extract:corr-42"))
    assert pres is not None
    assert pres.trigger_label == "On-Demand"
    assert pres.target_summary == "Correlation corr-42"


@pytest.mark.unit
def test_workflow_presentation_resolver_formats_energy_replay_prefixes() -> None:
    resolver = EnergyWorkflowRunPresentationResolver()
    for wf_id in ("wf-slice-replay-001", "wf-quarantine-reprocess-002"):
        pres = resolver.resolve_workflow_presentation(_summary(wf_id))
        assert pres is not None
        assert pres.category is WorkflowCategory.SYSTEM
        assert pres.trigger_label == "Manual (Audited)"
        assert pres.target_summary == wf_id


@pytest.mark.unit
def test_workflow_presentation_resolver_returns_none_for_platform_prefixes() -> None:
    resolver = EnergyWorkflowRunPresentationResolver()
    assert resolver.resolve_workflow_presentation(_summary("cmd:partner:abc")) is None
    assert resolver.resolve_workflow_presentation(_summary("wf-replay-123")) is None
