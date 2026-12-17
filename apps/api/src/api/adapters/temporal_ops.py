"""Production Temporal Client adapter implementing TemporalOpsPort & ReplayWorkflowDispatcherPort."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from enum import StrEnum

import structlog
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from api.ports import (
    ConnectionSyncOrchestratorPort,
    IngressTemporalDispatcherPort,
    LiveExtractionProgressDto,
    ReplayWorkflowDispatcherPort,
    TemporalOpsPort,
    TemporalWorkflowQueryPort,
    WorkflowOperationsPort,
)
from connections import (
    ConnectionsIdPrefix,
    SyncTriggerType,
)
from replay import REPLAY_ID_PREFIX
from security import scrub_string_value
from seedwork import (
    DomainError,
    ErrorCategory,
    JsonDict,
    JsonValue,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)
from temporal import (
    TemporalConnectionConfig,
    TemporalScheduleManager,
    TemporalWorkflowInspector,
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
    WorkflowTaskQueue,
    connect_temporal_client,
)

logger = structlog.get_logger(__name__)

DEFAULT_WORKFLOW_TASK_QUEUE = WorkflowTaskQueue.DEFAULT.value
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
    TemporalOpsPort,
    TemporalWorkflowQueryPort,
    ReplayWorkflowDispatcherPort,
    ConnectionSyncOrchestratorPort,
    WorkflowOperationsPort,
    IngressTemporalDispatcherPort,
):
    """Lazy-connecting, fail-closed Temporal client adapter for live progress, replays, syncs, and workflows."""

    def __init__(
        self,
        *,
        connection_config: TemporalConnectionConfig,
        task_queue: str = DEFAULT_WORKFLOW_TASK_QUEUE,
        replay_workflow_name: str | None = None,
        connection_entity_sync_workflow_name: str | None = None,
        progress_query_name: str = DEFAULT_PROGRESS_QUERY_NAME,
        client_connector: TemporalClientConnector | None = None,
        schedule_manager: TemporalScheduleManager | None = None,
        workflow_inspector: TemporalWorkflowInspector | None = None,
    ) -> None:
        self._config = connection_config
        self._task_queue = task_queue
        self._replay_workflow_name = (
            replay_workflow_name.strip() or None if replay_workflow_name is not None else None
        )
        self._connection_entity_sync_workflow_name = (
            connection_entity_sync_workflow_name.strip() or None
            if connection_entity_sync_workflow_name is not None
            else None
        )
        self._progress_query_name = progress_query_name
        self._connect: TemporalClientConnector = client_connector or connect_temporal_client
        self._schedules = schedule_manager or TemporalScheduleManager()
        self._inspector = workflow_inspector or TemporalWorkflowInspector()
        self._client: Client | None = None
        self._connect_lock = asyncio.Lock()

    async def resolve_client(self) -> Result[Client, DomainError]:
        """Expose lazy, fail-closed Temporal Client resolution for platform triggers."""
        return await self._ensure_client()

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

    async def _reset_client(self) -> None:
        async with self._connect_lock:
            self._client = None

    async def aclose(self) -> None:
        """Reset cached Temporal client reference during API shutdown."""
        await self._reset_client()

    async def query_workflow(
        self,
        *,
        workflow_id: str,
        query_name: str,
    ) -> Result[JsonValue | None, DomainError]:
        """Execute a generic Temporal @workflow.query returning a JSON-serializable value."""
        cleaned_wf_id = workflow_id.strip()
        cleaned_query = query_name.strip()
        if not cleaned_wf_id or not cleaned_query:
            return Result.ok(None)

        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()

        try:
            handle = client.get_workflow_handle(cleaned_wf_id)
            raw_result: JsonValue | None = await handle.query(cleaned_query)
        except RPCError as exc:
            if exc.status is RPCStatusCode.NOT_FOUND:
                return Result.ok(None)
            if exc.status in (RPCStatusCode.INVALID_ARGUMENT, RPCStatusCode.FAILED_PRECONDITION):
                logger.error(
                    "temporal_workflow_query_rejected",
                    workflow_id=cleaned_wf_id,
                    query_name=cleaned_query,
                    rpc_status=exc.status.name,
                    error=scrub_string_value(str(exc)),
                )
                return Result.fail(
                    ValidationError(
                        code="TEMPORAL_QUERY_REJECTED",
                        message=(
                            f"Temporal rejected query '{cleaned_query}' on workflow "
                            f"'{cleaned_wf_id}' ({exc.status.name})."
                        ),
                        remediation_hint="Verify the workflow query name and execution state.",
                    )
                )
            await self._reset_client()
            logger.exception(
                "temporal_workflow_query_failed",
                workflow_id=cleaned_wf_id,
                query_name=cleaned_query,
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
            await self._reset_client()
            logger.exception(
                "temporal_workflow_query_error",
                workflow_id=cleaned_wf_id,
                query_name=cleaned_query,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message=f"Temporal Server unreachable querying '{cleaned_wf_id}'.",
                    remediation_hint="Verify Temporal Server connectivity and retry.",
                )
            )

        return Result.ok(raw_result)

    async def query_extraction_progress(
        self, workflow_id: str
    ) -> Result[LiveExtractionProgressDto | None, DomainError]:
        """Query live slice counters from a running extraction workflow execution."""
        cleaned_wf_id = workflow_id.strip()
        if not cleaned_wf_id:
            return Result.ok(None)
        raw_res = await self.query_workflow(
            workflow_id=cleaned_wf_id,
            query_name=self._progress_query_name,
        )
        if raw_res.is_err:
            return Result.fail(raw_res.unwrap_err())
        return Result.ok(_parse_progress_payload(raw_res.unwrap(), workflow_id=cleaned_wf_id))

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
        if not self._replay_workflow_name:
            return Result.fail(
                TransientError(
                    code="REPLAY_WORKFLOW_UNCONFIGURED",
                    message="No replay workflow is registered by any enabled solution plugin.",
                    remediation_hint="Enable a solution plugin providing a replay workflow.",
                )
            )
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
            await self._reset_client()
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
        if not self._connection_entity_sync_workflow_name:
            return Result.fail(
                TransientError(
                    code="CONNECTION_SYNC_WORKFLOW_UNCONFIGURED",
                    message=(
                        "No connection entity sync workflow is registered by any enabled "
                        "solution plugin."
                    ),
                    remediation_hint="Enable a solution plugin providing a connection sync workflow.",
                )
            )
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
        return await self._invalidate_client_if_transient(
            await self._schedules.upsert_schedule(
                client_res.unwrap(),
                schedule_id=schedule_id,
                workflow_name=self._connection_entity_sync_workflow_name,
                workflow_id_prefix=f"sync:{connection_id}:{connection_entity_id}",
                workflow_arg=payload,
                task_queue=self._task_queue,
                schedule_interval=schedule_interval,
            )
        )

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        return await self._invalidate_client_if_transient(
            await self._schedules.delete_schedule(
                client_res.unwrap(),
                schedule_id=schedule_id,
            )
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
        sync_strategy: str | None = None,
    ) -> Result[str, DomainError]:
        if not self._connection_entity_sync_workflow_name:
            return Result.fail(
                TransientError(
                    code="CONNECTION_SYNC_WORKFLOW_UNCONFIGURED",
                    message=(
                        "No connection entity sync workflow is registered by any enabled "
                        "solution plugin."
                    ),
                    remediation_hint="Enable a solution plugin providing a connection sync workflow.",
                )
            )
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()
        wf_id = f"sync:{connection_id}:{connection_entity_id}:{generate_id(ConnectionsIdPrefix.SYNC_RUN)}"
        payload: dict[str, object] = {
            "connection_id": connection_id,
            "connection_entity_id": connection_entity_id,
            "trigger_type": trigger_type,
            "correlation_id": correlation_id,
            "sync_run_id": sync_run_id,
            "raw_event_audit_id": raw_event_audit_id,
            "sync_strategy": sync_strategy,
        }
        try:
            await client.start_workflow(
                self._connection_entity_sync_workflow_name,
                payload,
                id=wf_id,
                task_queue=self._task_queue,
            )
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            await self._reset_client()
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

    async def cancel_entity_sync(self, *, workflow_id: str) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.cancel_workflow(
            client_res.unwrap(),
            workflow_id=workflow_id,
            reason="Stopped by operator",
        )
        return await self._invalidate_client_if_transient(res)

    async def _invalidate_client_if_transient[T](
        self, result: Result[T, DomainError]
    ) -> Result[T, DomainError]:
        if result.is_err and result.unwrap_err().category is ErrorCategory.TRANSIENT:
            async with self._connect_lock:
                self._client = None
        return result

    async def list_workflows(
        self,
        *,
        status: WorkflowExecutionStatus | None = None,
        workflow_type: str | None = None,
        workflow_types: Sequence[str] | None = None,
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        page_size: int = 25,
        next_page_token: str | None = None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.list_workflows(
            client_res.unwrap(),
            status=status,
            workflow_type=workflow_type,
            workflow_types=workflow_types,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
            page_size=page_size,
            next_page_token=next_page_token,
        )
        return await self._invalidate_client_if_transient(res)

    async def get_workflow_detail(
        self,
        *,
        workflow_id: str,
        run_id: str | None = None,
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.get_workflow_detail(
            client_res.unwrap(),
            workflow_id=workflow_id,
            run_id=run_id,
        )
        return await self._invalidate_client_if_transient(res)

    async def cancel_workflow(
        self,
        *,
        workflow_id: str,
        reason: str = "",
        run_id: str | None = None,
    ) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.cancel_workflow(
            client_res.unwrap(),
            workflow_id=workflow_id,
            reason=reason,
            run_id=run_id,
        )
        return await self._invalidate_client_if_transient(res)

    async def terminate_workflow(
        self,
        *,
        workflow_id: str,
        reason: str,
        run_id: str | None = None,
    ) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.terminate_workflow(
            client_res.unwrap(),
            workflow_id=workflow_id,
            reason=reason,
            run_id=run_id,
        )
        return await self._invalidate_client_if_transient(res)

    async def list_schedules(
        self,
        *,
        page_size: int = 25,
        next_page_token: str | None = None,
    ) -> Result[WorkflowSchedulePage, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.list_schedules(
            client_res.unwrap(),
            page_size=page_size,
            next_page_token=next_page_token,
        )
        return await self._invalidate_client_if_transient(res)

    async def pause_schedule(self, *, schedule_id: str, note: str) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.pause_schedule(
            client_res.unwrap(),
            schedule_id=schedule_id,
            note=note,
        )
        return await self._invalidate_client_if_transient(res)

    async def unpause_schedule(self, *, schedule_id: str, note: str) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.unpause_schedule(
            client_res.unwrap(),
            schedule_id=schedule_id,
            note=note,
        )
        return await self._invalidate_client_if_transient(res)

    async def trigger_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        res = await self._inspector.trigger_schedule(
            client_res.unwrap(),
            schedule_id=schedule_id,
        )
        return await self._invalidate_client_if_transient(res)

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]:
        """Start a domain-agnostic Temporal COMMAND workflow idempotently by workflow_type."""
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()
        queue = (task_queue or self._task_queue).strip()
        try:
            await client.start_workflow(
                workflow_type.strip(),
                payload,
                id=workflow_id.strip(),
                task_queue=queue,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
            return Result.ok(workflow_id.strip())
        except WorkflowAlreadyStartedError:
            return Result.ok(workflow_id.strip())
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            logger.exception(
                "temporal_start_command_workflow_failed",
                workflow_type=workflow_type,
                workflow_id=workflow_id,
                task_queue=queue,
                error=scrub_string_value(str(exc)),
            )
            err = TransientError(
                code="TEMPORAL_START_COMMAND_FAILED",
                message=f"Failed to start command workflow '{workflow_type}': {scrub_string_value(str(exc))}",
                remediation_hint="Verify Temporal Server connectivity and target workflow registration.",
            )
            return await self._invalidate_client_if_transient(Result.fail(err))

    async def signal_command_workflow(
        self,
        *,
        workflow_id: str,
        signal_name: str,
        payload: JsonDict,
    ) -> Result[bool, DomainError]:
        """Send a Temporal signal; returns ok(False) cleanly when the target workflow is already closed."""
        client_res = await self._ensure_client()
        if client_res.is_err:
            return Result.fail(client_res.unwrap_err())
        client = client_res.unwrap()
        try:
            handle = client.get_workflow_handle(workflow_id.strip())
            await handle.signal(signal_name.strip(), payload)
            return Result.ok(True)
        except RPCError as exc:
            if exc.status in (RPCStatusCode.NOT_FOUND, RPCStatusCode.FAILED_PRECONDITION):
                return Result.ok(False)
            logger.exception(
                "temporal_signal_command_workflow_failed",
                workflow_id=workflow_id,
                signal_name=signal_name,
                rpc_status=exc.status.name,
                error=scrub_string_value(str(exc)),
            )
            err = TransientError(
                code="TEMPORAL_SIGNAL_COMMAND_FAILED",
                message=f"Failed to signal workflow '{workflow_id}': {scrub_string_value(str(exc))}",
                remediation_hint="Retry the callback signal once Temporal connectivity recovers.",
            )
            return await self._invalidate_client_if_transient(Result.fail(err))
        except (TimeoutError, OSError, RuntimeError) as exc:
            logger.exception(
                "temporal_signal_command_workflow_error",
                workflow_id=workflow_id,
                signal_name=signal_name,
                error=scrub_string_value(str(exc)),
            )
            err = TransientError(
                code="TEMPORAL_SIGNAL_COMMAND_FAILED",
                message=f"Failed to signal workflow '{workflow_id}': {scrub_string_value(str(exc))}",
                remediation_hint="Retry the callback signal once Temporal connectivity recovers.",
            )
            return await self._invalidate_client_if_transient(Result.fail(err))
