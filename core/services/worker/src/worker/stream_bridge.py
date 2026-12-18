"""Domain-agnostic Pub/Sub ingress bridge to Temporal stream-triggered workflows.

Supports three declarative ``StreamDispatchMode`` strategies:
- ``EXECUTE_SYNC``: micro-batch Claim-Check-safe execution awaiting ``StreamBatchWorkflowOutcome``
- ``START_ASYNC``: durable Claim-Check ``RawEventAudit`` persistence + async ``start_workflow``
- ``SIGNAL_WORKFLOW``: durable ``RawEventAudit`` persistence + correlation lookup + Temporal signal
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager

import structlog
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError, TemporalError
from temporalio.service import RPCError

from audit import RawEventAuditRepositoryPort
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from runtime import StreamTriggerSpec
from security import scrub_string_value
from seedwork import JsonDict, ValidationError, generate_id
from storage.ports import ObjectStoragePort
from temporal import (
    StreamBatchWorkflowOutcome,
    StreamCorrelationResolverPort,
    StreamDispatchMode,
    StreamMessageCoordinateDto,
    WorkflowTenantScopePort,
)
from worker.stream_chunking import (
    StreamBatchChunkPlan,
    WorkflowAsyncStartDispatcher,
    WorkflowBatchDispatcher,
    WorkflowSignalDispatcher,
    build_stream_batch_chunks,
    build_temporal_async_start_dispatcher,
    build_temporal_client_dispatcher,
    build_temporal_signal_dispatcher,
    is_non_retryable_workflow_failure,
    outcome_to_batch_disposition,
    plan_stream_batch_chunks,
)
from worker.stream_chunking import (
    _deterministic_batch_id as _deterministic_batch_id,
)
from worker.stream_chunking import (
    _extract_json_path as _extract_json_path,
)
from worker.stream_raw_events import (
    completed_batch_disposition,
    parse_json_object_bytes,
    partial_nack_disposition,
    persist_stream_raw_event,
)
from worker.stream_signal_handler import handle_signal_workflow_batch
from worker.stream_tenancy import (
    merge_batch_dispositions,
    partition_messages_by_tenant,
    resolve_scoped_workflow_id,
)

logger = structlog.get_logger(__name__)


class TemporalStreamBridge:
    """Generic ``BatchMessageHandler`` bridging Pub/Sub frames into Temporal workflows."""

    def __init__(
        self,
        *,
        trigger: StreamTriggerSpec,
        dispatch_workflow: WorkflowBatchDispatcher | None = None,
        start_workflow: WorkflowAsyncStartDispatcher | None = None,
        signal_workflow: WorkflowSignalDispatcher | None = None,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        correlation_resolver: StreamCorrelationResolverPort | None = None,
        source_transport: str = "KAFKA",
        bound_tenant_scope: Callable[[str], AbstractContextManager[None]] | None = None,
        workflow_scope: WorkflowTenantScopePort | None = None,
    ) -> None:
        if trigger.dispatch_mode is StreamDispatchMode.EXECUTE_SYNC and dispatch_workflow is None:
            raise ValueError("EXECUTE_SYNC stream bridge requires dispatch_workflow.")
        if trigger.dispatch_mode is StreamDispatchMode.START_ASYNC and (
            start_workflow is None or raw_event_repo is None
        ):
            raise ValueError(
                "START_ASYNC stream bridge requires start_workflow and raw_event_repo."
            )
        if trigger.dispatch_mode is StreamDispatchMode.SIGNAL_WORKFLOW and (
            signal_workflow is None or raw_event_repo is None or correlation_resolver is None
        ):
            raise ValueError(
                "SIGNAL_WORKFLOW stream bridge requires signal_workflow, raw_event_repo, "
                "and correlation_resolver."
            )
        self._trigger = trigger
        self._dispatch_workflow = dispatch_workflow
        self._start_workflow = start_workflow
        self._signal_workflow = signal_workflow
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage
        self._correlation_resolver = correlation_resolver
        self._source_transport = source_transport.strip().upper() or "KAFKA"
        self._bound_tenant_scope = bound_tenant_scope
        self._workflow_scope = workflow_scope

    @property
    def trigger(self) -> StreamTriggerSpec:
        return self._trigger

    async def _dispatch_mode_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        if self._trigger.dispatch_mode is StreamDispatchMode.EXECUTE_SYNC:
            return await self._handle_execute_sync(messages)
        if self._trigger.dispatch_mode is StreamDispatchMode.START_ASYNC:
            return await self._handle_start_async(messages)
        return await self._handle_signal_workflow(messages)

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        """Forward one micro-batch according to ``trigger.dispatch_mode`` and map broker verdicts."""
        if not messages:
            return BatchDisposition.ack_all()
        if self._bound_tenant_scope is None:
            return await self._dispatch_mode_batch(messages)
        groups, initial_verdicts = partition_messages_by_tenant(self._trigger, messages)
        group_results: list[tuple[Sequence[ReceivedMessage], BatchDisposition]] = []
        for tenant_id, tenant_msgs in groups.items():
            with self._bound_tenant_scope(tenant_id):
                disposition = await self._dispatch_mode_batch(tenant_msgs)
            group_results.append((tenant_msgs, disposition))
        return merge_batch_dispositions(messages, initial_verdicts, group_results)

    async def _handle_execute_sync(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        dispatch_fn = self._dispatch_workflow
        if dispatch_fn is None:
            raise RuntimeError("EXECUTE_SYNC bridge missing dispatch_workflow.")
        plan = plan_stream_batch_chunks(self._trigger, messages)
        rejected_coords: list[StreamMessageCoordinateDto] = list(plan.oversized_coordinates)
        total_processed = 0
        for chunk_input in plan.chunks:
            try:
                outcome = await dispatch_fn(chunk_input)
            except ApplicationError as exc:
                if exc.non_retryable:
                    logger.error(
                        "stream_bridge_workflow_non_retryable_rejected",
                        trigger_name=self._trigger.trigger_name,
                        workflow_type=self._trigger.workflow_type_name,
                        batch_id=chunk_input.batch_id,
                        error=scrub_string_value(str(exc)),
                    )
                    rejected_coords.extend(
                        StreamMessageCoordinateDto(ack_token=m.ack_token)
                        for m in chunk_input.messages
                    )
                    continue
                logger.exception(
                    "stream_bridge_workflow_execution_failed",
                    trigger_name=self._trigger.trigger_name,
                    workflow_type=self._trigger.workflow_type_name,
                    batch_id=chunk_input.batch_id,
                    error=scrub_string_value(str(exc)),
                )
                return BatchDisposition.nack_all()
            except WorkflowFailureError as exc:
                if is_non_retryable_workflow_failure(exc):
                    logger.error(
                        "stream_bridge_workflow_non_retryable_rejected",
                        trigger_name=self._trigger.trigger_name,
                        workflow_type=self._trigger.workflow_type_name,
                        batch_id=chunk_input.batch_id,
                        error=scrub_string_value(str(exc)),
                    )
                    rejected_coords.extend(
                        StreamMessageCoordinateDto(ack_token=m.ack_token)
                        for m in chunk_input.messages
                    )
                    continue
                logger.exception(
                    "stream_bridge_workflow_execution_failed",
                    trigger_name=self._trigger.trigger_name,
                    workflow_type=self._trigger.workflow_type_name,
                    batch_id=chunk_input.batch_id,
                    error=scrub_string_value(str(exc)),
                )
                return BatchDisposition.nack_all()
            except (TimeoutError, TemporalError, RPCError, ConnectionError, OSError) as exc:
                logger.exception(
                    "stream_bridge_workflow_execution_failed",
                    trigger_name=self._trigger.trigger_name,
                    workflow_type=self._trigger.workflow_type_name,
                    message_count=len(messages),
                    error=scrub_string_value(str(exc)),
                )
                return BatchDisposition.nack_all()

            if outcome.nack_batch:
                logger.error(
                    "stream_bridge_workflow_nacked",
                    trigger_name=self._trigger.trigger_name,
                    workflow_type=self._trigger.workflow_type_name,
                    batch_id=chunk_input.batch_id,
                    reason=outcome.failure_reason,
                )
                return BatchDisposition.nack_all()
            total_processed += outcome.processed_count
            rejected_coords.extend(outcome.rejected_coordinates)

        return outcome_to_batch_disposition(
            StreamBatchWorkflowOutcome(
                received_count=len(messages),
                processed_count=total_processed,
                rejected_coordinates=tuple(rejected_coords),
            )
        )

    async def _handle_start_async(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        start_fn = self._start_workflow
        raw_repo = self._raw_event_repo
        if start_fn is None or raw_repo is None:
            raise RuntimeError("START_ASYNC bridge missing required dependencies.")
        verdicts: dict[str, ConsumerVerdict] = {}

        for msg in messages:
            ack_token = msg.ack_token
            payload = parse_json_object_bytes(msg.payload_bytes)
            if payload is None:
                logger.error(
                    "stream_bridge_malformed_json_rejected",
                    trigger_name=self._trigger.trigger_name,
                    topic=msg.topic,
                    ack_token=ack_token,
                    partition=msg.partition,
                    offset=msg.offset,
                )
                verdicts[ack_token] = ConsumerVerdict.REJECT
                continue

            correlation_id = (
                str(payload.get("correlation_id")).strip()
                if isinstance(payload.get("correlation_id"), str)
                and str(payload.get("correlation_id")).strip()
                else generate_id("ig_cor")
            )
            event_name = (
                str(payload.get("event_name")).strip()
                if isinstance(payload.get("event_name"), str)
                and str(payload.get("event_name")).strip()
                else self._trigger.trigger_name
            )
            raw_res = await persist_stream_raw_event(
                raw_repo=raw_repo,
                object_storage=self._object_storage,
                trigger_name=self._trigger.trigger_name,
                msg=msg,
                payload=payload,
                correlation_id=correlation_id,
                event_type=event_name,
            )
            if raw_res.is_err:
                raw_err = raw_res.unwrap_err()
                logger.error(
                    "stream_bridge_raw_event_persist_failed",
                    trigger_name=self._trigger.trigger_name,
                    topic=msg.topic,
                    ack_token=ack_token,
                    partition=msg.partition,
                    offset=msg.offset,
                    error_code=raw_err.code,
                    error=raw_err.message,
                )
                if isinstance(raw_err, ValidationError):
                    verdicts[ack_token] = ConsumerVerdict.REJECT
                    continue
                return partial_nack_disposition(verdicts)
            raw_event = raw_res.unwrap()

            ext_key = (
                str(payload.get("batch_id") or payload.get("external_batch_id") or "").strip()
                or raw_event.payload_sha256
            )
            wf_hash = hashlib.sha256(f"{msg.topic}:{ext_key}".encode()).hexdigest()[:24]
            workflow_id = resolve_scoped_workflow_id(
                f"cmd-{self._trigger.trigger_name}-{wf_hash}",
                workflow_scope=self._workflow_scope,
                trigger_name=self._trigger.trigger_name,
            )
            if workflow_id is None:
                verdicts[ack_token] = ConsumerVerdict.REJECT
                continue
            start_payload: JsonDict = {
                "raw_event_id": raw_event.id,
                "correlation_id": correlation_id,
                "endpoint_slug": msg.topic,
                "event_name": event_name,
                "bronze_uri": raw_event.bronze_uri,
                "source_transport": self._source_transport,
            }
            raw_policy_key = payload.get("policy_key")
            if isinstance(raw_policy_key, str) and raw_policy_key.strip():
                start_payload["policy_key"] = raw_policy_key.strip().lower()
            try:
                await start_fn(workflow_id, start_payload)
            except (TimeoutError, TemporalError, RPCError, ConnectionError, OSError) as exc:
                logger.exception(
                    "stream_bridge_async_start_failed",
                    trigger_name=self._trigger.trigger_name,
                    workflow_id=workflow_id,
                    error=scrub_string_value(str(exc)),
                )
                return partial_nack_disposition(verdicts)
            verdicts[ack_token] = ConsumerVerdict.ACK
        return completed_batch_disposition(verdicts)

    async def _handle_signal_workflow(
        self, messages: Sequence[ReceivedMessage]
    ) -> BatchDisposition:
        signal_fn = self._signal_workflow
        resolver = self._correlation_resolver
        raw_repo = self._raw_event_repo
        if signal_fn is None or resolver is None or raw_repo is None:
            raise RuntimeError("SIGNAL_WORKFLOW bridge missing required dependencies.")
        return await handle_signal_workflow_batch(
            trigger=self._trigger,
            messages=messages,
            signal_fn=signal_fn,
            resolver=resolver,
            raw_repo=raw_repo,
            object_storage=self._object_storage,
            workflow_scope=self._workflow_scope,
        )


__all__ = [
    "StreamBatchChunkPlan",
    "TemporalStreamBridge",
    "WorkflowAsyncStartDispatcher",
    "WorkflowBatchDispatcher",
    "WorkflowSignalDispatcher",
    "build_stream_batch_chunks",
    "build_temporal_async_start_dispatcher",
    "build_temporal_client_dispatcher",
    "build_temporal_signal_dispatcher",
    "outcome_to_batch_disposition",
    "plan_stream_batch_chunks",
]
