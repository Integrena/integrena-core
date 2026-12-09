"""Temporal Replay Non-Determinism CI Gate for archived Energy workflow histories."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from temporalio.workflow import _Definition as TemporalWorkflowDefinition

from canonical import DomainError, JsonDict, JsonValue, Result
from energy.workers import ENERGY_PASSTHROUGH_MODULES
from energy.workflows import (
    HesVendorExtractChildWorkflow,
    MasterDataSyncWorkflow,
    MdmHesExtractWorkflow,
    MeterAssetSyncWorkflow,
    OutageEscalationSweepWorkflow,
    ReplayWorkflow,
    ServiceOrderSyncWorkflow,
    WorkOrderSyncWorkflow,
)
from temporal import replay_workflow_history_json

ALL_ENERGY_WORKFLOWS: tuple[type[object], ...] = (
    MdmHesExtractWorkflow,
    HesVendorExtractChildWorkflow,
    OutageEscalationSweepWorkflow,
    ServiceOrderSyncWorkflow,
    WorkOrderSyncWorkflow,
    MeterAssetSyncWorkflow,
    ReplayWorkflow,
    MasterDataSyncWorkflow,
)


def resolve_workflow_type_name(workflow_cls: type[object]) -> str:
    """Resolve the registered Temporal workflow type name directly from @workflow.defn metadata."""
    defn = TemporalWorkflowDefinition.from_class(workflow_cls)
    if defn is not None and defn.name:
        return defn.name
    return workflow_cls.__name__


ENERGY_WORKFLOW_TYPE_NAMES: dict[type[object], str] = {
    wf: resolve_workflow_type_name(wf) for wf in ALL_ENERGY_WORKFLOWS
}


def _extract_workflow_type_name(history_json: str) -> str | None:
    try:
        parsed: object = json.loads(history_json)
    except (json.JSONDecodeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    events = parsed.get("events")
    if not isinstance(events, list):
        return None
    for ev in events:
        if not isinstance(ev, dict):
            continue
        attrs = ev.get("workflowExecutionStartedEventAttributes")
        if isinstance(attrs, dict):
            wf_type = attrs.get("workflowType")
            if isinstance(wf_type, dict):
                raw_name = wf_type.get("name")
                if isinstance(raw_name, str) and raw_name.strip():
                    return raw_name.strip()
    return None


@dataclass(frozen=True)
class ReplayGateCase:
    """Single exported Temporal workflow history verification input."""

    workflow_id: str
    history_json: str


@dataclass(frozen=True)
class ReplayGateOutcome:
    """Per-history determinism check result."""

    workflow_id: str
    passed: bool
    workflow_type: str | None = None
    error: DomainError | None = None


@dataclass(frozen=True)
class ReplayGateReport:
    """Aggregated Temporal Replayer CI Gate report."""

    outcomes: tuple[ReplayGateOutcome, ...]
    missing_workflow_types: tuple[str, ...] = ()

    @property
    def covered_workflow_types(self) -> frozenset[str]:
        return frozenset(
            item.workflow_type
            for item in self.outcomes
            if item.passed and item.workflow_type is not None
        )

    @property
    def all_passed(self) -> bool:
        return (
            len(self.outcomes) > 0
            and len(self.missing_workflow_types) == 0
            and all(item.passed for item in self.outcomes)
        )

    @property
    def failed_outcomes(self) -> tuple[ReplayGateOutcome, ...]:
        return tuple(item for item in self.outcomes if not item.passed)

    def to_json_dict(self) -> JsonDict:
        covered: list[JsonValue] = [*sorted(self.covered_workflow_types)]
        missing: list[JsonValue] = list(self.missing_workflow_types)
        outcomes_list: list[JsonValue] = [
            {
                "workflow_id": o.workflow_id,
                "workflow_type": o.workflow_type,
                "passed": o.passed,
                "error_code": o.error.code if o.error is not None else None,
                "error_message": o.error.message if o.error is not None else None,
            }
            for o in self.outcomes
        ]
        return {
            "all_passed": self.all_passed,
            "total_histories": len(self.outcomes),
            "covered_workflow_types": covered,
            "missing_workflow_types": missing,
            "outcomes": outcomes_list,
        }


async def verify_energy_workflow_histories(
    cases: Sequence[ReplayGateCase],
    *,
    workflows: Sequence[type[object]] = ALL_ENERGY_WORKFLOWS,
    passthrough_modules: Sequence[str] = ENERGY_PASSTHROUGH_MODULES,
    require_all_workflows: bool = False,
) -> Result[ReplayGateReport, DomainError]:
    """Replay every archived Energy workflow JSON history to guarantee zero determinism breaks."""
    if not cases:
        return Result.fail(
            DomainError(
                code="EMPTY_REPLAY_GATE_CASES",
                message="At least one ReplayGateCase is required for Temporal replay verification.",
                remediation_hint="Provide one or more exported Temporal workflow history JSON files.",
                retryable=False,
            )
        )

    seen_ids: set[str] = set()
    for case in cases:
        if case.workflow_id in seen_ids:
            return Result.fail(
                DomainError(
                    code="DUPLICATE_REPLAY_WORKFLOW_ID",
                    message=f"Duplicate workflow_id '{case.workflow_id}' in replay gate cases.",
                    remediation_hint="Ensure every ReplayGateCase has a unique workflow_id.",
                    retryable=False,
                )
            )
        seen_ids.add(case.workflow_id)

    outcomes: list[ReplayGateOutcome] = []
    for case in cases:
        wf_type = _extract_workflow_type_name(case.history_json)
        res = await replay_workflow_history_json(
            workflows=workflows,
            workflow_id=case.workflow_id,
            history_json=case.history_json,
            passthrough_modules=passthrough_modules,
        )
        if res.is_ok:
            outcomes.append(
                ReplayGateOutcome(
                    workflow_id=case.workflow_id,
                    passed=True,
                    workflow_type=wf_type,
                )
            )
        else:
            outcomes.append(
                ReplayGateOutcome(
                    workflow_id=case.workflow_id,
                    passed=False,
                    workflow_type=wf_type,
                    error=res.unwrap_err(),
                )
            )

    missing: tuple[str, ...] = ()
    if require_all_workflows:
        covered = {o.workflow_type for o in outcomes if o.passed and o.workflow_type is not None}
        expected_names = tuple(resolve_workflow_type_name(wf) for wf in workflows)
        missing = tuple(name for name in expected_names if name not in covered)

    return Result.ok(ReplayGateReport(outcomes=tuple(outcomes), missing_workflow_types=missing))


def _load_history_cases_sync(directory: Path) -> Result[tuple[ReplayGateCase, ...], DomainError]:
    if not directory.is_dir():
        return Result.fail(
            DomainError(
                code="REPLAY_HISTORY_DIR_NOT_FOUND",
                message=f"Temporal replay history directory '{directory}' does not exist.",
                remediation_hint="Point verify_history_directory() at a directory containing *.json histories.",
                retryable=False,
            )
        )
    json_files = sorted(path for path in directory.glob("*.json") if path.is_file())
    cases: list[ReplayGateCase] = []
    for path in json_files:
        try:
            content = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError) as exc:
            return Result.fail(
                DomainError(
                    code="REPLAY_HISTORY_READ_FAILED",
                    message=f"Failed to read UTF-8 workflow history '{path.name}': {exc}",
                    remediation_hint="Ensure every *.json history fixture is a readable UTF-8 file.",
                    retryable=False,
                )
            )
        cases.append(ReplayGateCase(workflow_id=path.stem, history_json=content))
    return Result.ok(tuple(cases))


async def verify_history_directory(
    directory: Path,
    *,
    workflows: Sequence[type[object]] = ALL_ENERGY_WORKFLOWS,
    passthrough_modules: Sequence[str] = ENERGY_PASSTHROUGH_MODULES,
    require_all_workflows: bool = False,
) -> Result[ReplayGateReport, DomainError]:
    """Load and replay every ``*.json`` Temporal workflow history in ``directory``."""
    loaded_res = await asyncio.to_thread(_load_history_cases_sync, directory)
    if loaded_res.is_err:
        return Result.fail(loaded_res.unwrap_err())
    return await verify_energy_workflow_histories(
        loaded_res.unwrap(),
        workflows=workflows,
        passthrough_modules=passthrough_modules,
        require_all_workflows=require_all_workflows,
    )
