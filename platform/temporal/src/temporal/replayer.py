"""Deterministic Temporal Workflow Replayer harness for CI non-determinism verification."""

from __future__ import annotations

from collections.abc import Sequence

import structlog
from google.protobuf.json_format import ParseError as ProtobufJsonParseError
from temporalio.client import WorkflowHistory
from temporalio.converter import DataConverter
from temporalio.worker import Interceptor, Replayer
from temporalio.workflow import NondeterminismError

from canonical import DomainError, Result
from security import scrub_string_value
from temporal.runtime import build_sandbox_runner

logger = structlog.get_logger(__name__)


async def replay_workflow_history_json(
    *,
    workflows: Sequence[type[object]],
    workflow_id: str,
    history_json: str,
    passthrough_modules: Sequence[str] = (),
    data_converter: DataConverter | None = None,
    interceptors: Sequence[Interceptor] = (),
) -> Result[None, DomainError]:
    """Replay an exported Temporal workflow history JSON to guarantee zero determinism regressions."""
    clean_wf_id = workflow_id.strip()
    if not clean_wf_id:
        return Result.fail(
            DomainError(
                code="INVALID_WORKFLOW_ID",
                message="workflow_id must be non-empty for Temporal history replay.",
                remediation_hint="Provide the non-blank Temporal workflow_id for the exported history.",
                retryable=False,
            )
        )
    if not workflows:
        return Result.fail(
            DomainError(
                code="EMPTY_REPLAY_WORKFLOWS",
                message="At least one workflow class must be supplied to the Temporal Replayer.",
                remediation_hint="Pass the workflow classes expected in the exported history.",
                retryable=False,
            )
        )
    if not history_json.strip():
        return Result.fail(
            DomainError(
                code="INVALID_WORKFLOW_HISTORY_JSON",
                message=f"Workflow history JSON for '{clean_wf_id}' is empty.",
                remediation_hint="Export a valid JSON history via WorkflowHistory.to_json().",
                retryable=False,
            )
        )

    try:
        history = WorkflowHistory.from_json(clean_wf_id, history_json)
    except (ValueError, KeyError, TypeError, ProtobufJsonParseError) as exc:
        safe_err = scrub_string_value(str(exc))
        logger.error(
            "temporal_workflow_history_parse_failed",
            workflow_id=clean_wf_id,
            error_type=type(exc).__name__,
            error=safe_err,
        )
        return Result.fail(
            DomainError(
                code="INVALID_WORKFLOW_HISTORY_JSON",
                message=f"Malformed Temporal history JSON for '{clean_wf_id}': {safe_err}",
                remediation_hint="Export a valid JSON history via temporalio WorkflowHistory.to_json().",
                retryable=False,
            )
        )

    try:
        replayer = Replayer(
            workflows=list(workflows),
            data_converter=data_converter or DataConverter.default,
            interceptors=list(interceptors),
            workflow_runner=build_sandbox_runner(passthrough_modules=passthrough_modules),
        )
        await replayer.replay_workflow(history)
    except NondeterminismError as exc:
        safe_err = scrub_string_value(str(exc))
        logger.error(
            "temporal_workflow_replay_nondeterminism",
            workflow_id=clean_wf_id,
            error=safe_err,
        )
        return Result.fail(
            DomainError(
                code="TEMPORAL_REPLAY_NONDETERMINISM",
                message=f"Temporal history replay detected non-determinism for '{clean_wf_id}': {safe_err}",
                remediation_hint=(
                    "Wrap breaking workflow changes in workflow.patched('patch-id') "
                    "or use Temporal Worker Versioning."
                ),
                retryable=False,
            )
        )
    except Exception as exc:  # noqa: BLE001  # Replayer boundary surfaces unknown workflow / sandbox errors
        safe_err = scrub_string_value(str(exc))
        logger.error(
            "temporal_workflow_replay_failed",
            workflow_id=clean_wf_id,
            error_type=type(exc).__name__,
            error=safe_err,
        )
        return Result.fail(
            DomainError(
                code="TEMPORAL_REPLAY_FAILED",
                message=f"Temporal history replay failed for '{clean_wf_id}': {safe_err}",
                remediation_hint="Verify all workflow classes and passthrough modules are registered.",
                retryable=False,
            )
        )
    return Result.ok(None)
