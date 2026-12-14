"""Domain-agnostic Pub/Sub micro-batch ingress bridge to Temporal ``@stream_trigger`` workflows."""

from __future__ import annotations

import hashlib
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta

import structlog
from temporalio.client import Client, WorkflowFailureError
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    TemporalError,
    WorkflowAlreadyStartedError,
)
from temporalio.service import RPCError

from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from temporal import (
    MAX_TEMPORAL_PAYLOAD_BYTES,
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamMessageCoordinateDto,
    WorkflowStreamTriggerSpec,
)

logger = structlog.get_logger(__name__)

# Conservative wire overhead margin below 1.5 MiB Claim-Check ceiling.
_DEFAULT_MAX_CHUNK_WIRE_BYTES = MAX_TEMPORAL_PAYLOAD_BYTES - 250_000
_PER_MESSAGE_ENVELOPE_OVERHEAD_BYTES = 160
_DEFAULT_EXECUTION_TIMEOUT_SECONDS = 120.0

WorkflowBatchDispatcher = Callable[
    [StreamBatchWorkflowInput], Awaitable[StreamBatchWorkflowOutcome]
]


@dataclass(frozen=True)
class StreamBatchChunkPlan:
    """Partitioned Claim-Check-safe workflow chunks plus any single oversized frames rejected upfront."""

    chunks: tuple[StreamBatchWorkflowInput, ...]
    oversized_coordinates: tuple[StreamMessageCoordinateDto, ...] = ()


def _estimate_encoded_wire_bytes(msg: ReceivedMessage) -> int:
    b64_len = ((len(msg.payload_bytes) + 2) // 3) * 4
    key_len = len(msg.key.encode("utf-8")) if msg.key is not None else 0
    topic_len = len(msg.topic.encode("utf-8"))
    message_id_len = len(msg.message_id.encode("utf-8"))
    return b64_len + key_len + topic_len + message_id_len + _PER_MESSAGE_ENVELOPE_OVERHEAD_BYTES


def _deterministic_batch_id(trigger_name: str, messages: Sequence[ReceivedMessage]) -> str:
    coords = ",".join(f"{msg.partition}:{msg.offset}" for msg in messages)
    raw = f"{trigger_name}:{messages[0].topic}:{coords}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def plan_stream_batch_chunks(
    trigger: WorkflowStreamTriggerSpec,
    messages: Sequence[ReceivedMessage],
    *,
    max_chunk_wire_bytes: int = _DEFAULT_MAX_CHUNK_WIRE_BYTES,
) -> StreamBatchChunkPlan:
    """Slice raw Pub/Sub messages into Claim-Check-safe chunks and reject oversized single frames."""
    if not messages:
        return StreamBatchChunkPlan(chunks=())
    if max_chunk_wire_bytes <= 0:
        raise ValueError("max_chunk_wire_bytes must be positive.")

    chunks: list[StreamBatchWorkflowInput] = []
    oversized: list[StreamMessageCoordinateDto] = []
    current_raw: list[ReceivedMessage] = []
    current_dtos: list[StreamBatchMessageDto] = []
    current_bytes = 256

    def _flush() -> None:
        if not current_raw:
            return
        chunks.append(
            StreamBatchWorkflowInput(
                batch_id=_deterministic_batch_id(trigger.trigger_name, current_raw),
                source_topic=current_raw[0].topic,
                messages=tuple(current_dtos),
            )
        )
        current_raw.clear()
        current_dtos.clear()

    for msg in messages:
        msg_bytes = _estimate_encoded_wire_bytes(msg)
        if 256 + msg_bytes > max_chunk_wire_bytes:
            logger.error(
                "stream_bridge_oversized_message_rejected",
                trigger_name=trigger.trigger_name,
                topic=msg.topic,
                partition=msg.partition,
                offset=msg.offset,
                message_id=msg.message_id,
                estimated_wire_bytes=256 + msg_bytes,
                max_chunk_wire_bytes=max_chunk_wire_bytes,
            )
            oversized.append(StreamMessageCoordinateDto(partition=msg.partition, offset=msg.offset))
            continue

        if current_dtos and (current_bytes + msg_bytes > max_chunk_wire_bytes):
            _flush()
            current_bytes = 256

        current_raw.append(msg)
        current_dtos.append(
            StreamBatchMessageDto.from_raw(
                topic=msg.topic,
                partition=msg.partition,
                offset=msg.offset,
                message_id=msg.message_id,
                payload_bytes=msg.payload_bytes,
                key=msg.key,
            )
        )
        current_bytes += msg_bytes

    _flush()
    return StreamBatchChunkPlan(
        chunks=tuple(chunks),
        oversized_coordinates=tuple(oversized),
    )


def build_stream_batch_chunks(
    trigger: WorkflowStreamTriggerSpec,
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
    overrides = {
        (coord.partition, coord.offset): ConsumerVerdict.REJECT
        for coord in outcome.rejected_coordinates
    }
    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.ACK,
        overrides=overrides,
    )


def build_temporal_client_dispatcher(
    client: Client,
    trigger: WorkflowStreamTriggerSpec,
    *,
    execution_timeout_seconds: float = _DEFAULT_EXECUTION_TIMEOUT_SECONDS,
) -> WorkflowBatchDispatcher:
    """Create a dispatcher executing ``trigger.workflow_type_name`` idempotently via Temporal."""

    async def _dispatch(batch_input: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        workflow_id = f"stream-{trigger.trigger_name}-{batch_input.batch_id}"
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


def _is_non_retryable_workflow_failure(exc: WorkflowFailureError) -> bool:
    cause: BaseException | None = exc.cause
    if isinstance(cause, ActivityError):
        cause = cause.cause
    return isinstance(cause, ApplicationError) and cause.non_retryable


class TemporalStreamBridge:
    """Generic ``BatchMessageHandler`` bridging Pub/Sub micro-batches into Temporal workflows."""

    def __init__(
        self,
        *,
        trigger: WorkflowStreamTriggerSpec,
        dispatch_workflow: WorkflowBatchDispatcher,
    ) -> None:
        self._trigger = trigger
        self._dispatch_workflow = dispatch_workflow

    @property
    def trigger(self) -> WorkflowStreamTriggerSpec:
        return self._trigger

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        """Forward one micro-batch chunk(s) to Temporal and map verdicts back to Pub/Sub."""
        if not messages:
            return BatchDisposition.ack_all()

        plan = plan_stream_batch_chunks(self._trigger, messages)
        rejected_coords: list[StreamMessageCoordinateDto] = list(plan.oversized_coordinates)
        total_processed = 0
        for chunk_input in plan.chunks:
            try:
                outcome = await self._dispatch_workflow(chunk_input)
            except WorkflowFailureError as exc:
                if _is_non_retryable_workflow_failure(exc):
                    logger.error(
                        "stream_bridge_workflow_non_retryable_rejected",
                        trigger_name=self._trigger.trigger_name,
                        workflow_type=self._trigger.workflow_type_name,
                        batch_id=chunk_input.batch_id,
                        error=str(exc),
                    )
                    rejected_coords.extend(
                        StreamMessageCoordinateDto(partition=m.partition, offset=m.offset)
                        for m in chunk_input.messages
                    )
                    continue
                logger.exception(
                    "stream_bridge_workflow_execution_failed",
                    trigger_name=self._trigger.trigger_name,
                    workflow_type=self._trigger.workflow_type_name,
                    batch_id=chunk_input.batch_id,
                    error=str(exc),
                )
                return BatchDisposition.nack_all()
            except (TimeoutError, TemporalError, RPCError, ConnectionError, OSError) as exc:
                logger.exception(
                    "stream_bridge_workflow_execution_failed",
                    trigger_name=self._trigger.trigger_name,
                    workflow_type=self._trigger.workflow_type_name,
                    message_count=len(messages),
                    error=str(exc),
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
