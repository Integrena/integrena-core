"""Production Temporal Client adapter implementing TemporalOpsPort & ReplayWorkflowDispatcherPort."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from enum import StrEnum

import structlog
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from api.ports import (
    ConnectionSyncOrchestratorPort,
    LiveExtractionProgressDto,
    ReplayWorkflowDispatcherPort,
    TemporalOpsPort,
)
from canonical import IdPrefix, SyncTriggerType
from replay import REPLAY_ID_PREFIX
from security import scrub_string_value
from seedwork import DomainError, JsonDict, Result, TransientError, generate_id
from temporal import (
    TemporalConnectionConfig,
    TemporalScheduleManager,
    WorkflowTaskQueue,
    connect_temporal_client,
)

logger = structlog.get_logger(__name__)

DEFAULT_WORKFLOW_TASK_QUEUE = WorkflowTaskQueue.DEFAULT.value
DEFAULT_REPLAY_WORKFLOW_NAME = "energy.ReplayWorkflow"
DEFAULT_CONNECTION_ENTITY_SYNC_WORKFLOW_NAME = "energy.ConnectionEntitySyncWorkflow"
DEFAULT_PROGRESS_QUERY_NAME = "progress"


class ReplayKind(StrEnum):
    """Canonical pipeline replay workflow modes executed on Temporal command workers."""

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


type TemporalClientConnector = Callable[[TemporalConnectionConfig], Awaitable[Client]]


class TemporalOpsAdapter(
    TemporalOpsPort, ReplayWorkflowDispatcherPort, ConnectionSyncOrchestratorPort
):
    """Lazy-connecting, fail-closed Temporal client adapter for live progress, replays, and syncs."""

    def __init__(
        self,
        *,
        connection_config: TemporalConnectionConfig,
        task_queue: str = DEFAULT_WORKFLOW_TASK_QUEUE,
        replay_workflow_name: str = DEFAULT_REPLAY_WORKFLOW_NAME,
        connection_entity_sync_workflow_name: str = DEFAULT_CONNECTION_ENTITY_SYNC_WORKFLOW_NAME,
        progress_query_name: str = DEFAULT_PROGRESS_QUERY_NAME,
        client_connector: TemporalClientConnector | None = None,
        schedule_manager: TemporalScheduleManager | None = None,
    ) -> None:
        self._config = connection_config
        self._task_queue = task_queue
        self._replay_workflow_name = replay_workflow_name
        self._connection_entity_sync_workflow_name = connection_entity_sync_workflow_name
        self._progress_query_name = progress_query_name
        self._connect: TemporalClientConnector = client_connector or connect_temporal_client
        self._schedules = schedule_manager or TemporalScheduleManager()
        self._client: Client | None = None
        self._connect_lock = asyncio.Lock()

    async def _ensure_client(self) -> Result[Client, DomainError]:
        if self._client is not None:
            return Result.ok(self._client)
        async with self._connect_lock:
            if self._client is not None:
                return Result.ok(self._client)
            try:
                client = await self._connect(self._config)
            except (RPCError, TimeoutError, OSError, RuntimeError, ValueError) as exc:
                logger.exception(
                    "temporal_client_connect_unavailable",
                    target_host=self._config.target_host,
                    namespace=self._config.namespace,
                    error=scrub_string_value(str(exc)),
                )
                return Result.fail(
                    TransientError(
                        code="TEMPORAL_UNAVAILABLE",
                        message=f"Temporal Server at '{self._config.target_host}' is unavailable.",
                        remediation_hint=(
                            "Verify Temporal Server health and Temporal address configuration."
                        ),
                    )
                )
            self._client = client
            return Result.ok(client)

    async def aclose(self) -> None:
        """Reset cached Temporal client reference during API shutdown."""
        async with self._connect_lock:
            self._client = None

    async def query_extraction_progress(
        self, workflow_id: str
    ) -> Result[LiveExtractionProgressDto | None, DomainError]:
        """Query live slice counters from a running MdmHesExtractWorkflow execution."""
        cleaned_wf_id = workflow_id.strip()
        if not cleaned_wf_id:
            return Result.ok(None)

        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()

        try:
            handle = client.get_workflow_handle(cleaned_wf_id)
            raw_result = await handle.query(self._progress_query_name)
        except RPCError as exc:
            if exc.status is RPCStatusCode.NOT_FOUND:
                return Result.ok(None)
            self._client = None
            logger.exception(
                "temporal_progress_query_failed",
                workflow_id=cleaned_wf_id,
                rpc_status=exc.status.name,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message=f"Failed to query Temporal workflow '{cleaned_wf_id}'.",
                    remediation_hint="Verify Temporal Server connectivity and workflow status.",
                )
            )
        except (TimeoutError, OSError, RuntimeError) as exc:
            self._client = None
            logger.exception(
                "temporal_progress_query_error",
                workflow_id=cleaned_wf_id,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message=f"Temporal Server unreachable querying '{cleaned_wf_id}'.",
                    remediation_hint="Verify Temporal Server connectivity and retry.",
                )
            )

        return Result.ok(_parse_progress_payload(raw_result, workflow_id=cleaned_wf_id))

    async def _start_replay_workflow(
        self,
        *,
        replay_kind: str,
        target_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        artifact_uri: str | None = None,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()

        wf_id = f"replay:{replay_kind.lower()}:{target_id}:{generate_id(REPLAY_ID_PREFIX)}"
        payload: dict[str, object] = {
            "replay_kind": replay_kind,
            "target_id": target_id,
            "correlation_id": correlation_id,
            "actor_subject": actor_subject,
            "reason": reason,
            "artifact_uri": artifact_uri,
            "trace_id": trace_id,
            "payload_override": payload_override,
        }
        try:
            await client.start_workflow(
                self._replay_workflow_name,
                payload,
                id=wf_id,
                task_queue=self._task_queue,
            )
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            self._client = None
            logger.exception(
                "temporal_replay_workflow_start_failed",
                replay_kind=replay_kind,
                target_id=target_id,
                workflow_id=wf_id,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message=f"Unable to dispatch Temporal replay workflow '{wf_id}'.",
                    remediation_hint=(
                        "Verify Temporal Server and default-tier worker health, then retry."
                    ),
                )
            )

        logger.info(
            "temporal_replay_workflow_started",
            replay_kind=replay_kind,
            target_id=target_id,
            workflow_id=wf_id,
            task_queue=self._task_queue,
            actor_subject=actor_subject,
        )
        return Result.ok(wf_id)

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
        return await self._start_replay_workflow(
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
        return await self._start_replay_workflow(
            replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
            target_id=batch_id,
            correlation_id=batch_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=quarantine_uri,
            payload_override=payload_override,
        )

    async def trigger_stage_replay(
        self,
        *,
        replay_kind: str,
        target_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        artifact_uri: str | None = None,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        return await self._start_replay_workflow(
            replay_kind=replay_kind,
            target_id=target_id,
            correlation_id=correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=artifact_uri,
            trace_id=trace_id,
            payload_override=payload_override,
        )

    async def upsert_sync_schedule(
        self,
        *,
        schedule_id: str,
        connection_id: str,
        connection_entity_id: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        payload: dict[str, object] = {
            "connection_id": connection_id,
            "connection_entity_id": connection_entity_id,
            "trigger_type": SyncTriggerType.SCHEDULED.value,
            "correlation_id": f"sched:{schedule_id}",
            "sync_run_id": None,
            "raw_event_audit_id": None,
        }
        return await self._schedules.upsert_schedule(
            client_res.unwrap(),
            schedule_id=schedule_id,
            workflow_name=self._connection_entity_sync_workflow_name,
            workflow_id_prefix=f"sync:{connection_id}:{connection_entity_id}",
            workflow_arg=payload,
            task_queue=self._task_queue,
            schedule_interval=schedule_interval,
        )

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        return await self._schedules.delete_schedule(
            client_res.unwrap(),
            schedule_id=schedule_id,
        )

    async def trigger_connection_entity_sync(
        self,
        *,
        connection_id: str,
        connection_entity_id: str,
        trigger_type: str,
        correlation_id: str,
        sync_run_id: str | None = None,
        raw_event_audit_id: str | None = None,
    ) -> Result[str, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()
        wf_id = f"sync:{connection_id}:{connection_entity_id}:{generate_id(IdPrefix.SYNC_RUN)}"
        payload: dict[str, object] = {
            "connection_id": connection_id,
            "connection_entity_id": connection_entity_id,
            "trigger_type": trigger_type,
            "correlation_id": correlation_id,
            "sync_run_id": sync_run_id,
            "raw_event_audit_id": raw_event_audit_id,
        }
        try:
            await client.start_workflow(
                self._connection_entity_sync_workflow_name,
                payload,
                id=wf_id,
                task_queue=self._task_queue,
            )
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            self._client = None
            logger.exception(
                "temporal_connection_entity_sync_start_failed",
                connection_id=connection_id,
                connection_entity_id=connection_entity_id,
                workflow_id=wf_id,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message=f"Unable to dispatch Connection Entity Sync workflow '{wf_id}'.",
                    remediation_hint=(
                        "Verify Temporal Server and default-tier worker health, then retry."
                    ),
                )
            )
        logger.info(
            "temporal_connection_entity_sync_started",
            connection_id=connection_id,
            connection_entity_id=connection_entity_id,
            workflow_id=wf_id,
            trigger_type=trigger_type,
        )
        return Result.ok(wf_id)
