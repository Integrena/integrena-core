"""Claim-Check-safe micro-batch chunk planning and Temporal client dispatch builders."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta

import structlog
from temporalio.client import Client, WorkflowFailureError
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    WorkflowAlreadyStartedError,
)
from temporalio.service import RPCError, RPCStatusCode

from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from runtime import StreamTriggerSpec
from seedwork import JsonDict
from temporal import (
    MAX_TEMPORAL_PAYLOAD_BYTES,
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamMessageCoordinateDto,
    WorkflowTenantScopePort,
    validate_temporal_payload_size,
)

logger = structlog.get_logger(__name__)

_DEFAULT_MAX_CHUNK_WIRE_BYTES = MAX_TEMPORAL_PAYLOAD_BYTES - 250_000
_PER_MESSAGE_ENVELOPE_OVERHEAD_BYTES = 160
_DEFAULT_EXECUTION_TIMEOUT_SECONDS = 120.0

WorkflowBatchDispatcher = Callable[
    [StreamBatchWorkflowInput], Awaitable[StreamBatchWorkflowOutcome]
]
WorkflowAsyncStartDispatcher = Callable[[str, JsonDict], Awaitable[None]]
WorkflowSignalDispatcher = Callable[[str, str, JsonDict], Awaitable[bool]]


@dataclass(frozen=True)
class StreamBatchChunkPlan:
    """Partitioned Claim-Check-safe workflow chunks plus any single oversized frames rejected upfront."""

    chunks: tuple[StreamBatchWorkflowInput, ...]
    oversized_coordinates: tuple[StreamMessageCoordinateDto, ...] = ()


def _estimate_encoded_wire_bytes(msg: ReceivedMessage) -> int:
    b64_len = ((len(msg.payload_bytes) + 2) // 3) * 4
    key_len = len(msg.key.encode("utf-8")) if msg.key is not None else 0
    topic_len = len(msg.topic.encode("utf-8"))
    ack_token_len = len(msg.ack_token.encode("utf-8"))
    message_id_len = len(msg.message_id.encode("utf-8"))
    return (
        b64_len
        + key_len
        + topic_len
        + ack_token_len
        + message_id_len
        + _PER_MESSAGE_ENVELOPE_OVERHEAD_BYTES
    )


def _deterministic_batch_id(trigger_name: str, messages: Sequence[ReceivedMessage]) -> str:
    sorted_ids_json = json.dumps(
        sorted(msg.message_id for msg in messages),
        separators=(",", ":"),
    )
    raw = f"{trigger_name}:{messages[0].topic}:{sorted_ids_json}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def _extract_json_path(payload: JsonDict, path: str) -> str | None:
    current: object = payload
    for segment in path.split("."):
        if not isinstance(current, dict):
            return None
        current = current.get(segment)
    if isinstance(current, str) and current.strip():
        return current.strip()
    if isinstance(current, int) and not isinstance(current, bool):
        return str(current)
    return None


def plan_stream_batch_chunks(
    trigger: StreamTriggerSpec,
    messages: Sequence[ReceivedMessage],
    *,
    max_chunk_wire_bytes: int = _DEFAULT_MAX_CHUNK_WIRE_BYTES,
) -> StreamBatchChunkPlan:
    """Slice raw Pub/Sub messages into Claim-Check-safe chunks and reject oversized single frames."""
    if not messages:
        return StreamBatchChunkPlan(chunks=())
    if max_chunk_wire_bytes <= 0:
        raise ValueError("max_chunk_wire_bytes must be positive.")

    effective_wire_limit = min(max_chunk_wire_bytes, MAX_TEMPORAL_PAYLOAD_BYTES)
    chunks: list[StreamBatchWorkflowInput] = []
    oversized: list[StreamMessageCoordinateDto] = []
    current_raw: list[ReceivedMessage] = []
    current_dtos: list[StreamBatchMessageDto] = []
    current_bytes = 256

    def _emit_verified(
        raw_slice: Sequence[ReceivedMessage],
        dto_slice: Sequence[StreamBatchMessageDto],
    ) -> None:
        if not raw_slice:
            return
        candidate = StreamBatchWorkflowInput(
            batch_id=_deterministic_batch_id(trigger.trigger_name, raw_slice),
            source_topic=raw_slice[0].topic,
            messages=tuple(dto_slice),
        )
        size_res = validate_temporal_payload_size(candidate, max_bytes=effective_wire_limit)
        if size_res.is_ok:
            chunks.append(candidate)
            return
        if len(raw_slice) > 1:
            mid = len(raw_slice) // 2
            _emit_verified(raw_slice[:mid], dto_slice[:mid])
            _emit_verified(raw_slice[mid:], dto_slice[mid:])
            return
        msg_single = raw_slice[0]
        logger.error(
            "stream_bridge_oversized_message_rejected",
            trigger_name=trigger.trigger_name,
            topic=msg_single.topic,
            ack_token=msg_single.ack_token,
            partition=msg_single.partition,
            offset=msg_single.offset,
            message_id=msg_single.message_id,
            max_chunk_wire_bytes=effective_wire_limit,
            error=size_res.unwrap_err().message,
        )
        oversized.append(StreamMessageCoordinateDto(ack_token=msg_single.ack_token))

    def _flush() -> None:
        if not current_raw:
            return
        _emit_verified(tuple(current_raw), tuple(current_dtos))
        current_raw.clear()
        current_dtos.clear()

    for msg in messages:
        msg_bytes = _estimate_encoded_wire_bytes(msg)
        if 256 + msg_bytes > effective_wire_limit:
            logger.error(
                "stream_bridge_oversized_message_rejected",
                trigger_name=trigger.trigger_name,
                topic=msg.topic,
                ack_token=msg.ack_token,
                partition=msg.partition,
                offset=msg.offset,
                message_id=msg.message_id,
                estimated_wire_bytes=256 + msg_bytes,
                max_chunk_wire_bytes=effective_wire_limit,
            )
            oversized.append(StreamMessageCoordinateDto(ack_token=msg.ack_token))
            continue

        if current_dtos and (current_bytes + msg_bytes > effective_wire_limit):
            _flush()
            current_bytes = 256

        current_raw.append(msg)
        current_dtos.append(
            StreamBatchMessageDto.from_raw(
                topic=msg.topic,
                ack_token=msg.ack_token,
                message_id=msg.message_id,
                payload_bytes=msg.payload_bytes,
                key=msg.key,
                partition=msg.partition,
                offset=msg.offset,
            )
        )
        current_bytes += msg_bytes

    _flush()
    return StreamBatchChunkPlan(
        chunks=tuple(chunks),
        oversized_coordinates=tuple(oversized),
    )


def build_stream_batch_chunks(
    trigger: StreamTriggerSpec,
    messages: Sequence[ReceivedMessage],
    *,
    max_chunk_wire_bytes: int = _DEFAULT_MAX_CHUNK_WIRE_BYTES,
) -> list[StreamBatchWorkflowInput]:
    """Return Claim-Check-safe ``StreamBatchWorkflowInput`` chunks (oversized frames excluded)."""
    return list(
        plan_stream_batch_chunks(
            trigger,
            messages,
            max_chunk_wire_bytes=max_chunk_wire_bytes,
        ).chunks
    )


def outcome_to_batch_disposition(outcome: StreamBatchWorkflowOutcome) -> BatchDisposition:
    """Translate a workflow ``StreamBatchWorkflowOutcome`` into broker ACK/REJECT/NACK verdicts."""
    if outcome.nack_batch:
        return BatchDisposition.nack_all()
    if not outcome.rejected_coordinates:
        return BatchDisposition.ack_all()
    overrides = {coord.ack_token: ConsumerVerdict.REJECT for coord in outcome.rejected_coordinates}
    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.ACK,
        overrides=overrides,
    )


def build_temporal_client_dispatcher(
    client: Client,
    trigger: StreamTriggerSpec,
    *,
    execution_timeout_seconds: float = _DEFAULT_EXECUTION_TIMEOUT_SECONDS,
    workflow_scope: WorkflowTenantScopePort | None = None,
) -> WorkflowBatchDispatcher:
    """Create a synchronous dispatcher executing ``trigger.workflow_type_name`` via Temporal."""

    async def _dispatch(batch_input: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        raw_workflow_id = f"stream-{trigger.trigger_name}-{batch_input.batch_id}"
        workflow_id = raw_workflow_id
        if workflow_scope is not None:
            scoped_res = workflow_scope.format_workflow_id(raw_workflow_id)
            if scoped_res.is_err:
                raise ApplicationError(scoped_res.unwrap_err().message, non_retryable=True)
            workflow_id = scoped_res.unwrap()
        try:
            result: StreamBatchWorkflowOutcome = await client.execute_workflow(
                trigger.workflow_type_name,
                batch_input,
                id=workflow_id,
                task_queue=trigger.task_queue.value,
                id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
                execution_timeout=timedelta(seconds=execution_timeout_seconds),
                result_type=StreamBatchWorkflowOutcome,
            )
            return result
        except WorkflowAlreadyStartedError:
            logger.info(
                "stream_bridge_workflow_already_started_attaching",
                trigger_name=trigger.trigger_name,
                workflow_id=workflow_id,
                batch_id=batch_input.batch_id,
            )
            handle = client.get_workflow_handle(
                workflow_id,
                result_type=StreamBatchWorkflowOutcome,
            )
            existing_result: StreamBatchWorkflowOutcome = await handle.result()
            return existing_result

    return _dispatch


def build_temporal_async_start_dispatcher(
    client: Client,
    trigger: StreamTriggerSpec,
    *,
    workflow_scope: WorkflowTenantScopePort | None = None,
) -> WorkflowAsyncStartDispatcher:
    """Create an idempotent asynchronous ``start_workflow`` dispatcher for ``START_ASYNC`` triggers."""

    async def _start(workflow_id: str, start_payload: JsonDict) -> None:
        resolved_id = workflow_id
        if workflow_scope is not None:
            scoped_res = workflow_scope.format_workflow_id(workflow_id)
            if scoped_res.is_err:
                raise ApplicationError(scoped_res.unwrap_err().message, non_retryable=True)
            resolved_id = scoped_res.unwrap()
        try:
            await client.start_workflow(
                trigger.workflow_type_name,
                start_payload,
                id=resolved_id,
                task_queue=trigger.task_queue.value,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
        except WorkflowAlreadyStartedError:
            logger.info(
                "stream_bridge_async_workflow_already_started",
                trigger_name=trigger.trigger_name,
                workflow_id=resolved_id,
            )

    return _start


def build_temporal_signal_dispatcher(client: Client) -> WorkflowSignalDispatcher:
    """Create a Temporal signal dispatcher returning ``False`` when the workflow is already closed."""

    async def _signal(workflow_id: str, signal_name: str, signal_payload: JsonDict) -> bool:
        handle = client.get_workflow_handle(workflow_id)
        try:
            await handle.signal(signal_name, signal_payload)
            return True
        except RPCError as exc:
            if exc.status in (RPCStatusCode.NOT_FOUND, RPCStatusCode.FAILED_PRECONDITION):
                return False
            raise

    return _signal


def is_non_retryable_workflow_failure(exc: WorkflowFailureError) -> bool:
    cause: BaseException | None = exc.cause
    if isinstance(cause, ActivityError):
        cause = cause.cause
    return isinstance(cause, ApplicationError) and cause.non_retryable


__all__ = [
    "StreamBatchChunkPlan",
    "WorkflowAsyncStartDispatcher",
    "WorkflowBatchDispatcher",
    "WorkflowSignalDispatcher",
    "_extract_json_path",
    "build_stream_batch_chunks",
    "build_temporal_async_start_dispatcher",
    "build_temporal_client_dispatcher",
    "build_temporal_signal_dispatcher",
    "is_non_retryable_workflow_failure",
    "outcome_to_batch_disposition",
    "plan_stream_batch_chunks",
]
