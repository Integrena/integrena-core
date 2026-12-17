"""Energy-vertical workflow ID prefix presentation resolver."""

from __future__ import annotations

from collections.abc import Callable

from http_api import WorkflowRunPresentation, WorkflowRunPresentationResolverPort
from temporal import WorkflowCategory, WorkflowExecutionSummary


def _format_outage_stream(wf_id: str) -> WorkflowRunPresentation:
    batch_id = wf_id.removeprefix("stream-outage_telemetry-")
    short_batch = batch_id[:10] if len(batch_id) > 10 else batch_id
    return WorkflowRunPresentation(
        trigger_label="Stream",
        target_summary=f"energy.outages.realtime · Batch {short_batch}",
    )


def _format_outage_escalation(wf_id: str) -> WorkflowRunPresentation:
    scope = wf_id.removeprefix("outage-esc:").strip()
    return WorkflowRunPresentation(
        trigger_label="Scheduled",
        target_summary=f"Feeder {scope}" if scope else None,
    )


def _format_disconnect_command_stream(wf_id: str) -> WorkflowRunPresentation:
    batch_hash = wf_id.removeprefix("cmd-remote_disconnect_commands-")
    short_hash = batch_hash[:10] if len(batch_hash) > 10 else batch_hash
    return WorkflowRunPresentation(
        trigger_label="Stream",
        target_summary=f"energy.commands.inbound · Batch {short_hash}",
    )


def _format_mdm_extract(wf_id: str) -> WorkflowRunPresentation:
    corr = wf_id.removeprefix("mdm-extract:").strip()
    return WorkflowRunPresentation(
        trigger_label="On-Demand",
        target_summary=f"Correlation {corr}" if corr else None,
    )


def _format_energy_replay(wf_id: str) -> WorkflowRunPresentation:
    return WorkflowRunPresentation(
        category=WorkflowCategory.SYSTEM,
        trigger_label="Manual (Audited)",
        target_summary=wf_id,
    )


type _PrefixFormatter = Callable[[str], WorkflowRunPresentation]

_ENERGY_PREFIX_RULES: tuple[tuple[str, _PrefixFormatter], ...] = (
    ("stream-outage_telemetry-", _format_outage_stream),
    ("outage-esc:", _format_outage_escalation),
    ("cmd-remote_disconnect_commands-", _format_disconnect_command_stream),
    ("mdm-extract:", _format_mdm_extract),
    ("wf-slice-replay-", _format_energy_replay),
    ("wf-quarantine-reprocess-", _format_energy_replay),
)


class EnergyWorkflowRunPresentationResolver(WorkflowRunPresentationResolverPort):
    """Formats Energy-specific Temporal workflow ID conventions for the Workflows UI."""

    def resolve_workflow_presentation(
        self,
        summary: WorkflowExecutionSummary,
    ) -> WorkflowRunPresentation | None:
        wf_id = summary.workflow_id.strip()
        for prefix, formatter in _ENERGY_PREFIX_RULES:
            if wf_id.startswith(prefix):
                return formatter(wf_id)
        return None
