"""Internal Temporal workflow/schedule mutation command helpers for TemporalOpsAdapter."""

from __future__ import annotations

import structlog
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from api.adapters._temporal_ops_support import TemporalOpsRuntime
from connections import ConnectionsIdPrefix, SyncTriggerType
from replay import REPLAY_ID_PREFIX
from security import scrub_string_value
from seedwork import DomainError, JsonDict, Result, TransientError, generate_id
from temporal import TemporalScheduleManager

logger = structlog.get_logger(__name__)


async def dispatch_replay_workflow(
    runtime: TemporalOpsRuntime,
    *,
    workflow_name: str | None,
    task_queue: str,
    replay_kind: str,
    target_id: str,
    correlation_id: str,
    actor_subject: str,
    reason: str,
    artifact_uri: str | None = None,
    trace_id: str | None = None,
    payload_override: JsonDict | None = None,
) -> Result[str, DomainError]:
    if not workflow_name:
        return Result.fail(
            TransientError(
                code="REPLAY_WORKFLOW_UNCONFIGURED",
                message="No replay workflow is registered by any enabled solution plugin.",
                remediation_hint="Enable a solution plugin providing a replay workflow.",
            )
        )
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    raw_wf_id = f"replay:{replay_kind.lower()}:{target_id}:{generate_id(REPLAY_ID_PREFIX)}"
    wf_id_res = runtime.scope_workflow_id(raw_wf_id)
    if wf_id_res.is_err:
        return Result.fail(wf_id_res.unwrap_err())
    wf_id = wf_id_res.unwrap()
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
        await client_res.unwrap().start_workflow(
            workflow_name, payload, id=wf_id, task_queue=task_queue
        )
    except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
        await runtime.reset_client()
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
        task_queue=task_queue,
        actor_subject=actor_subject,
    )
    return Result.ok(wf_id)


async def upsert_entity_sync_schedule(
    runtime: TemporalOpsRuntime,
    schedules: TemporalScheduleManager,
    *,
    workflow_name: str | None,
    task_queue: str,
    schedule_id: str,
    connection_id: str,
    connection_entity_id: str,
    schedule_interval: str,
) -> Result[str, DomainError]:
    if not workflow_name:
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
    sched_res = runtime.scope_schedule_id(schedule_id)
    if sched_res.is_err:
        return Result.fail(sched_res.unwrap_err())
    wf_prefix_res = runtime.scope_workflow_id(f"sync:{connection_id}:{connection_entity_id}")
    if wf_prefix_res.is_err:
        return Result.fail(wf_prefix_res.unwrap_err())
    client_res = await runtime.ensure_client()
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
    return await runtime.invalidate_client_if_transient(
        await schedules.upsert_schedule(
            client_res.unwrap(),
            schedule_id=sched_res.unwrap(),
            workflow_name=workflow_name,
            workflow_id_prefix=wf_prefix_res.unwrap(),
            workflow_arg=payload,
            task_queue=task_queue,
            schedule_interval=schedule_interval,
        )
    )


async def delete_entity_sync_schedule(
    runtime: TemporalOpsRuntime,
    schedules: TemporalScheduleManager,
    *,
    schedule_id: str,
) -> Result[None, DomainError]:
    sched_res = runtime.scope_schedule_id(schedule_id)
    if sched_res.is_err:
        return Result.fail(sched_res.unwrap_err())
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    return await runtime.invalidate_client_if_transient(
        await schedules.delete_schedule(client_res.unwrap(), schedule_id=sched_res.unwrap())
    )


async def dispatch_entity_sync_workflow(
    runtime: TemporalOpsRuntime,
    *,
    workflow_name: str | None,
    task_queue: str,
    connection_id: str,
    connection_entity_id: str,
    trigger_type: str,
    correlation_id: str,
    sync_run_id: str | None = None,
    raw_event_audit_id: str | None = None,
    sync_strategy: str | None = None,
) -> Result[str, DomainError]:
    if not workflow_name:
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
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    raw_wf_id = (
        f"sync:{connection_id}:{connection_entity_id}:{generate_id(ConnectionsIdPrefix.SYNC_RUN)}"
    )
    wf_id_res = runtime.scope_workflow_id(raw_wf_id)
    if wf_id_res.is_err:
        return Result.fail(wf_id_res.unwrap_err())
    wf_id = wf_id_res.unwrap()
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
        await client_res.unwrap().start_workflow(
            workflow_name, payload, id=wf_id, task_queue=task_queue
        )
    except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
        await runtime.reset_client()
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


async def start_command_execution(
    runtime: TemporalOpsRuntime,
    *,
    default_task_queue: str,
    workflow_type: str,
    workflow_id: str,
    payload: JsonDict,
    task_queue: str | None = None,
) -> Result[str, DomainError]:
    wf_id_res = runtime.scope_workflow_id(workflow_id.strip())
    if wf_id_res.is_err:
        return Result.fail(wf_id_res.unwrap_err())
    scoped_wf_id = wf_id_res.unwrap()
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    queue = (task_queue or default_task_queue).strip()
    try:
        await client_res.unwrap().start_workflow(
            workflow_type.strip(),
            payload,
            id=scoped_wf_id,
            task_queue=queue,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
        return Result.ok(scoped_wf_id)
    except WorkflowAlreadyStartedError:
        return Result.ok(scoped_wf_id)
    except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
        scrubbed = scrub_string_value(str(exc))
        logger.exception(
            "temporal_start_command_workflow_failed",
            workflow_type=workflow_type,
            workflow_id=workflow_id,
            task_queue=queue,
            error=scrubbed,
        )
        err = TransientError(
            code="TEMPORAL_START_COMMAND_FAILED",
            message=f"Failed to start command workflow '{workflow_type}': {scrubbed}",
            remediation_hint="Verify Temporal Server connectivity and target workflow registration.",
        )
        return await runtime.invalidate_client_if_transient(Result.fail(err))


async def signal_command_execution(
    runtime: TemporalOpsRuntime,
    *,
    workflow_id: str,
    signal_name: str,
    payload: JsonDict,
) -> Result[bool, DomainError]:
    owned_res = runtime.assert_owned_id(workflow_id.strip())
    if owned_res.is_err:
        return Result.fail(owned_res.unwrap_err())
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    try:
        handle = client_res.unwrap().get_workflow_handle(owned_res.unwrap())
        await handle.signal(signal_name.strip(), payload)
        return Result.ok(True)
    except RPCError as exc:
        if exc.status in (RPCStatusCode.NOT_FOUND, RPCStatusCode.FAILED_PRECONDITION):
            return Result.ok(False)
        scrubbed = scrub_string_value(str(exc))
        logger.exception(
            "temporal_signal_command_workflow_failed",
            workflow_id=workflow_id,
            signal_name=signal_name,
            rpc_status=exc.status.name,
            error=scrubbed,
        )
        err = TransientError(
            code="TEMPORAL_SIGNAL_COMMAND_FAILED",
            message=f"Failed to signal workflow '{workflow_id}': {scrubbed}",
            remediation_hint="Retry the callback signal once Temporal connectivity recovers.",
        )
        return await runtime.invalidate_client_if_transient(Result.fail(err))
    except (TimeoutError, OSError, RuntimeError) as exc:
        scrubbed = scrub_string_value(str(exc))
        logger.exception(
            "temporal_signal_command_workflow_error",
            workflow_id=workflow_id,
            signal_name=signal_name,
            error=scrubbed,
        )
        err = TransientError(
            code="TEMPORAL_SIGNAL_COMMAND_FAILED",
            message=f"Failed to signal workflow '{workflow_id}': {scrubbed}",
            remediation_hint="Retry the callback signal once Temporal connectivity recovers.",
        )
        return await runtime.invalidate_client_if_transient(Result.fail(err))
