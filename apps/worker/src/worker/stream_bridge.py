"""Domain-agnostic Pub/Sub ingress bridge to Temporal ``@stream_trigger`` workflows.

Supports three declarative ``StreamDispatchMode`` strategies:
- ``EXECUTE_SYNC``: micro-batch Claim-Check-safe execution awaiting ``StreamBatchWorkflowOutcome``
- ``START_ASYNC``: durable Claim-Check ``RawEventAudit`` persistence + async ``start_workflow``
- ``SIGNAL_WORKFLOW``: durable ``RawEventAudit`` persistence + correlation lookup + Temporal signal
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

import structlog
from sqlalchemy.exc import SQLAlchemyError
from temporalio.client import Client, WorkflowFailureError
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    TemporalError,
    WorkflowAlreadyStartedError,
)
from temporalio.service import RPCError, RPCStatusCode

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
)
from database import DatabaseError
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, JsonDict, Result, TransientError, ValidationError, generate_id
from storage.ports import ObjectStoragePort
from temporal import (
    MAX_TEMPORAL_PAYLOAD_BYTES,
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamDispatchMode,
    StreamMessageCoordinateDto,
    WorkflowStreamTriggerSpec,
    validate_temporal_payload_size,
)

logger = structlog.get_logger(__name__)

# Conservative wire overhead margin below 1.5 MiB Claim-Check ceiling.
_DEFAULT_MAX_CHUNK_WIRE_BYTES = MAX_TEMPORAL_PAYLOAD_BYTES - 250_000
_PER_MESSAGE_ENVELOPE_OVERHEAD_BYTES = 160
_DEFAULT_EXECUTION_TIMEOUT_SECONDS = 120.0

WorkflowBatchDispatcher = Callable[
    [StreamBatchWorkflowInput], Awaitable[StreamBatchWorkflowOutcome]
]
WorkflowAsyncStartDispatcher = Callable[[str, JsonDict], Awaitable[None]]
WorkflowSignalDispatcher = Callable[[str, str, JsonDict], Awaitable[bool]]


@dataclass(frozen=True)
class StreamSignalTarget:
    """Resolved target workflow execution for an inbound ``SIGNAL_WORKFLOW`` Kafka event."""

    workflow_id: str
    record_id: str | None = None
    is_terminal: bool = False


class StreamCorrelationResolverPort(Protocol):
    """Domain-agnostic Port resolving a correlation key to a running Temporal workflow ID."""

    async def resolve_signal_target(
        self,
        *,
        correlation_key: str,
        payload: JsonDict,
    ) -> Result[StreamSignalTarget | None, DomainError]: ...

    async def record_late_signal(
        self,
        *,
        record_id: str,
        payload: JsonDict,
    ) -> Result[None, DomainError]: ...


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
    overrides = {coord.ack_token: ConsumerVerdict.REJECT for coord in outcome.rejected_coordinates}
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
    """Create a synchronous dispatcher executing ``trigger.workflow_type_name`` via Temporal."""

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


def build_temporal_async_start_dispatcher(
    client: Client,
    trigger: WorkflowStreamTriggerSpec,
) -> WorkflowAsyncStartDispatcher:
    """Create an idempotent asynchronous ``start_workflow`` dispatcher for ``START_ASYNC`` triggers."""

    async def _start(workflow_id: str, start_payload: JsonDict) -> None:
        try:
            await client.start_workflow(
                trigger.workflow_type_name,
                start_payload,
                id=workflow_id,
                task_queue=trigger.task_queue.value,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            )
        except WorkflowAlreadyStartedError:
            logger.info(
                "stream_bridge_async_workflow_already_started",
                trigger_name=trigger.trigger_name,
                workflow_id=workflow_id,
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


def _is_non_retryable_workflow_failure(exc: WorkflowFailureError) -> bool:
    cause: BaseException | None = exc.cause
    if isinstance(cause, ActivityError):
        cause = cause.cause
    return isinstance(cause, ApplicationError) and cause.non_retryable


class TemporalStreamBridge:
    """Generic ``BatchMessageHandler`` bridging Pub/Sub frames into Temporal workflows."""

    def __init__(
        self,
        *,
        trigger: WorkflowStreamTriggerSpec,
        dispatch_workflow: WorkflowBatchDispatcher | None = None,
        start_workflow: WorkflowAsyncStartDispatcher | None = None,
        signal_workflow: WorkflowSignalDispatcher | None = None,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        correlation_resolver: StreamCorrelationResolverPort | None = None,
        source_transport: str = "KAFKA",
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

    @property
    def trigger(self) -> WorkflowStreamTriggerSpec:
        return self._trigger

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        """Forward one micro-batch according to ``trigger.dispatch_mode`` and map broker verdicts."""
        if not messages:
            return BatchDisposition.ack_all()
        if self._trigger.dispatch_mode is StreamDispatchMode.EXECUTE_SYNC:
            return await self._handle_execute_sync(messages)
        if self._trigger.dispatch_mode is StreamDispatchMode.START_ASYNC:
            return await self._handle_start_async(messages)
        return await self._handle_signal_workflow(messages)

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
                        StreamMessageCoordinateDto(ack_token=m.ack_token)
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

    async def _persist_raw_event(
        self,
        *,
        msg: ReceivedMessage,
        payload: JsonDict,
        correlation_id: str,
        event_type: str,
    ) -> Result[RawEventAudit, DomainError]:
        raw_repo = self._raw_event_repo
        if raw_repo is None:
            raise RuntimeError("Stream bridge missing raw_event_repo.")
        source_system = str(payload.get("source_system") or msg.topic).strip().lower()
        raw_dedup_key = f"stream:{msg.topic}:{msg.message_id}"
        if len(raw_dedup_key) <= 255:
            dedup_key = raw_dedup_key
        else:
            full_hash = hashlib.sha256(f"{msg.topic}:{msg.message_id}".encode()).hexdigest()[:32]
            dedup_key = f"stream:{msg.topic[:180]}:{full_hash}"
        try:
            existing = await raw_repo.get_by_dedup_key(
                source_system=source_system,
                event_type=event_type,
                external_dedup_key=dedup_key,
            )
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            logger.exception(
                "stream_bridge_raw_event_db_error",
                trigger_name=self._trigger.trigger_name,
                topic=msg.topic,
                ack_token=msg.ack_token,
                partition=msg.partition,
                offset=msg.offset,
                error=str(exc),
            )
            return Result.fail(
                TransientError(
                    code="STREAM_RAW_EVENT_DB_UNAVAILABLE",
                    message=f"Transient database error checking raw stream event: {exc}",
                    remediation_hint="Retry processing the broker batch after DB connectivity recovers.",
                )
            )
        if existing is not None:
            return Result.ok(existing)

        digest = hashlib.sha256(msg.payload_bytes).hexdigest()
        inline_json: JsonDict | None = payload
        bronze_uri: str | None = None
        if len(msg.payload_bytes) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
            if self._object_storage is None:
                return Result.fail(
                    TransientError(
                        code="OBJECT_STORAGE_REQUIRED",
                        message="Payload exceeds inline JSONB limit and no ObjectStoragePort is configured.",
                        remediation_hint="Inject ObjectStoragePort into TemporalStreamBridge.",
                    )
                )
            msg_id_suffix = hashlib.sha256(msg.message_id.encode("utf-8")).hexdigest()[:12]
            key = f"bronze/stream/{self._trigger.trigger_name}/{digest[:16]}_{msg_id_suffix}.json"
            put_res = await self._object_storage.put_bytes(
                key,
                msg.payload_bytes,
                content_type="application/json",
            )
            if put_res.is_err:
                return Result.fail(put_res.unwrap_err())
            bronze_uri = put_res.unwrap()
            inline_json = None

        raw_res = RawEventAudit.received(
            source_system=source_system,
            event_type=event_type,
            payload_sha256=digest,
            payload_bytes=len(msg.payload_bytes),
            received_at_utc=datetime.now(UTC),
            external_dedup_key=dedup_key,
            correlation_id=correlation_id,
            request_payload_json=inline_json,
            bronze_uri=bronze_uri,
        )
        if raw_res.is_err:
            return Result.fail(raw_res.unwrap_err())
        try:
            return await raw_repo.save(raw_res.unwrap())
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            logger.exception(
                "stream_bridge_raw_event_db_error",
                trigger_name=self._trigger.trigger_name,
                topic=msg.topic,
                ack_token=msg.ack_token,
                partition=msg.partition,
                offset=msg.offset,
                error=str(exc),
            )
            return Result.fail(
                TransientError(
                    code="STREAM_RAW_EVENT_DB_UNAVAILABLE",
                    message=f"Transient database error saving raw stream event: {exc}",
                    remediation_hint="Retry processing the broker batch after DB connectivity recovers.",
                )
            )

    async def _handle_start_async(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        start_fn = self._start_workflow
        if start_fn is None:
            raise RuntimeError("START_ASYNC bridge missing start_workflow.")
        verdicts: dict[str, ConsumerVerdict] = {}

        for msg in messages:
            ack_token = msg.ack_token
            payload = _parse_json_object_bytes(msg.payload_bytes)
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
            raw_res = await self._persist_raw_event(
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
                return _partial_nack_disposition(verdicts)
            raw_event = raw_res.unwrap()

            ext_key = (
                str(payload.get("batch_id") or payload.get("external_batch_id") or "").strip()
                or raw_event.payload_sha256
            )
            wf_hash = hashlib.sha256(f"{msg.topic}:{ext_key}".encode()).hexdigest()[:24]
            workflow_id = f"cmd-{self._trigger.trigger_name}-{wf_hash}"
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
                    error=str(exc),
                )
                return _partial_nack_disposition(verdicts)
            verdicts[ack_token] = ConsumerVerdict.ACK

        return _completed_batch_disposition(verdicts)

    async def _handle_signal_workflow(
        self,
        messages: Sequence[ReceivedMessage],
    ) -> BatchDisposition:
        signal_fn = self._signal_workflow
        resolver = self._correlation_resolver
        signal_name = self._trigger.signal_name
        corr_path = self._trigger.correlation_key_path
        if signal_fn is None or resolver is None or signal_name is None or corr_path is None:
            raise RuntimeError("SIGNAL_WORKFLOW bridge missing required dependencies.")

        verdicts: dict[str, ConsumerVerdict] = {}

        for msg in messages:
            ack_token = msg.ack_token
            payload = _parse_json_object_bytes(msg.payload_bytes)
            if payload is None:
                logger.error(
                    "stream_bridge_malformed_signal_json_rejected",
                    trigger_name=self._trigger.trigger_name,
                    topic=msg.topic,
                    ack_token=ack_token,
                    partition=msg.partition,
                    offset=msg.offset,
                )
                verdicts[ack_token] = ConsumerVerdict.REJECT
                continue

            corr_key = _extract_json_path(payload, corr_path)
            if not corr_key:
                for fallback_path in self._trigger.fallback_correlation_key_paths:
                    corr_key = _extract_json_path(payload, fallback_path)
                    if corr_key:
                        break
            if not corr_key and msg.key and msg.key.strip():
                corr_key = msg.key.strip()
            if not corr_key:
                logger.error(
                    "stream_bridge_signal_missing_correlation_key",
                    trigger_name=self._trigger.trigger_name,
                    correlation_key_path=corr_path,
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
            raw_res = await self._persist_raw_event(
                msg=msg,
                payload=payload,
                correlation_id=correlation_id,
                event_type=signal_name,
            )
            if raw_res.is_err:
                raw_err = raw_res.unwrap_err()
                logger.error(
                    "stream_bridge_signal_raw_event_persist_failed",
                    trigger_name=self._trigger.trigger_name,
                    ack_token=ack_token,
                    error_code=raw_err.code,
                    error=raw_err.message,
                )
                if isinstance(raw_err, ValidationError):
                    verdicts[ack_token] = ConsumerVerdict.REJECT
                    continue
                return _partial_nack_disposition(verdicts)
            raw_event = raw_res.unwrap()

            target_res = await resolver.resolve_signal_target(
                correlation_key=corr_key,
                payload=payload,
            )
            if target_res.is_err:
                target_err = target_res.unwrap_err()
                logger.error(
                    "stream_bridge_signal_correlation_lookup_failed",
                    trigger_name=self._trigger.trigger_name,
                    correlation_key=corr_key,
                    error_code=target_err.code,
                    error=target_err.message,
                )
                return _partial_nack_disposition(verdicts)
            target = target_res.unwrap()

            if target is None:
                logger.error(
                    "stream_bridge_signal_target_not_found",
                    trigger_name=self._trigger.trigger_name,
                    correlation_key=corr_key,
                    topic=msg.topic,
                    ack_token=ack_token,
                    partition=msg.partition,
                    offset=msg.offset,
                )
                verdicts[ack_token] = ConsumerVerdict.REJECT
                continue

            late_payload = _build_claim_check_late_payload(
                raw_event=raw_event,
                payload=payload,
            )
            if target.is_terminal:
                if target.record_id is not None:
                    late_res = await resolver.record_late_signal(
                        record_id=target.record_id,
                        payload=late_payload,
                    )
                    if late_res.is_err:
                        logger.error(
                            "stream_bridge_late_signal_nacked",
                            trigger_name=self._trigger.trigger_name,
                            record_id=target.record_id,
                            error=late_res.unwrap_err().message,
                        )
                        return _partial_nack_disposition(verdicts)
                verdicts[ack_token] = ConsumerVerdict.ACK
                continue

            signal_payload: JsonDict = {
                "raw_event_id": raw_event.id,
                "correlation_id": correlation_id,
                "correlation_key": corr_key,
                "endpoint_slug": msg.topic,
                "event_name": signal_name,
                "bronze_uri": raw_event.bronze_uri,
            }
            try:
                delivered = await signal_fn(
                    target.workflow_id,
                    signal_name,
                    signal_payload,
                )
            except (TimeoutError, TemporalError, RPCError, ConnectionError, OSError) as exc:
                logger.exception(
                    "stream_bridge_signal_delivery_failed",
                    trigger_name=self._trigger.trigger_name,
                    workflow_id=target.workflow_id,
                    signal_name=signal_name,
                    error=str(exc),
                )
                return _partial_nack_disposition(verdicts)

            if not delivered and target.record_id is not None:
                late_res = await resolver.record_late_signal(
                    record_id=target.record_id,
                    payload=late_payload,
                )
                if late_res.is_err:
                    logger.error(
                        "stream_bridge_late_signal_nacked",
                        trigger_name=self._trigger.trigger_name,
                        record_id=target.record_id,
                        error=late_res.unwrap_err().message,
                    )
                    return _partial_nack_disposition(verdicts)
            verdicts[ack_token] = ConsumerVerdict.ACK

        return _completed_batch_disposition(verdicts)


def _partial_nack_disposition(
    verdicts: dict[str, ConsumerVerdict],
) -> BatchDisposition:
    if not verdicts:
        return BatchDisposition.nack_all()
    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.NACK,
        overrides=verdicts,
    )


def _completed_batch_disposition(
    verdicts: dict[str, ConsumerVerdict],
) -> BatchDisposition:
    rejected = {
        token: verdict for token, verdict in verdicts.items() if verdict is ConsumerVerdict.REJECT
    }
    if not rejected:
        return BatchDisposition.ack_all()
    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.ACK,
        overrides=rejected,
    )


def _build_claim_check_late_payload(
    *,
    raw_event: RawEventAudit,
    payload: JsonDict,
) -> JsonDict:
    if raw_event.bronze_uri is not None:
        return {
            "raw_event_id": raw_event.id,
            "bronze_uri": raw_event.bronze_uri,
            "payload_sha256": raw_event.payload_sha256,
            "payload_bytes": raw_event.payload_bytes,
        }
    return payload


def _parse_json_object_bytes(raw_bytes: bytes) -> JsonDict | None:
    try:
        parsed: object = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(parsed, dict):
        return None
    return {str(k): v for k, v in parsed.items()}
