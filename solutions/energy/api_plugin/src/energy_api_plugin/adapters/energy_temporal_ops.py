"""Energy Temporal operations adapter wrapping Layer-1 query and replay dispatcher ports."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum

from energy_api_plugin.ports import EnergyTemporalOpsPort, LiveExtractionProgressDto
from http_api import ReplayWorkflowDispatcherPort, TemporalWorkflowQueryPort
from seedwork import DomainError, JsonDict, Result, TransientError

DEFAULT_PROGRESS_QUERY_NAME = "progress"


class ReplayKind(StrEnum):
    """Canonical Energy pipeline replay workflow modes executed on Temporal command workers."""

    SLICE_REPLAY = "SLICE_REPLAY"
    BRONZE_REPLAY = "BRONZE_REPLAY"
    QUARANTINE_REPROCESS = "QUARANTINE_REPROCESS"
    DELIVERY_REPLAY = "DELIVERY_REPLAY"


def _as_int(raw: object, *, default: int = 0) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int):
        return default
    return max(0, raw)


def _as_str(raw: object, *, default: str) -> str:
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return default


def _parse_progress_payload(
    raw: object,
    *,
    workflow_id: str,
) -> LiveExtractionProgressDto | None:
    if not isinstance(raw, Mapping):
        return None
    raw_map: dict[str, object] = {str(k): v for k, v in raw.items()}
    return LiveExtractionProgressDto(
        correlation_id=_as_str(raw_map.get("correlation_id"), default=workflow_id),
        total_slices=_as_int(raw_map.get("total_slices")),
        dispatched_slices=_as_int(raw_map.get("dispatched_slices")),
        completed_slices=_as_int(raw_map.get("completed_slices")),
        failed_slices=_as_int(raw_map.get("failed_slices")),
        timed_out_slices=_as_int(raw_map.get("timed_out_slices")),
    )


class EnergyTemporalOpsAdapter(EnergyTemporalOpsPort):
    """Composes Layer-1 TemporalWorkflowQueryPort + ReplayWorkflowDispatcherPort for Energy ops."""

    def __init__(
        self,
        *,
        workflow_query: TemporalWorkflowQueryPort | None,
        replay_dispatcher: ReplayWorkflowDispatcherPort | None,
        progress_query_name: str = DEFAULT_PROGRESS_QUERY_NAME,
    ) -> None:
        self._workflow_query = workflow_query
        self._replay_dispatcher = replay_dispatcher
        self._progress_query_name = progress_query_name

    async def query_extraction_progress(
        self, workflow_id: str
    ) -> Result[LiveExtractionProgressDto | None, DomainError]:
        cleaned_wf_id = workflow_id.strip()
        if not cleaned_wf_id:
            return Result.ok(None)
        if self._workflow_query is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal workflow query adapter is not configured.",
                    remediation_hint="Configure TemporalWorkflowQueryPort on ApiPluginRuntimeContext.",
                )
            )
        raw_res = await self._workflow_query.query_workflow(
            workflow_id=cleaned_wf_id,
            query_name=self._progress_query_name,
        )
        if raw_res.is_err:
            return Result.fail(raw_res.unwrap_err())
        return Result.ok(_parse_progress_payload(raw_res.unwrap(), workflow_id=cleaned_wf_id))

    async def trigger_slice_replay(
        self,
        *,
        job_id: str,
        slice_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        if self._replay_dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Configure ReplayWorkflowDispatcherPort on ApiPluginRuntimeContext.",
                )
            )
        return await self._replay_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.SLICE_REPLAY.value,
            target_id=slice_id,
            correlation_id=correlation_id or job_id,
            actor_subject=actor_subject,
            reason=reason,
            payload_override=payload_override,
        )

    async def trigger_quarantine_reprocess(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        if self._replay_dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Configure ReplayWorkflowDispatcherPort on ApiPluginRuntimeContext.",
                )
            )
        return await self._replay_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
            target_id=batch_id,
            correlation_id=batch_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=quarantine_uri,
            payload_override=payload_override,
        )
