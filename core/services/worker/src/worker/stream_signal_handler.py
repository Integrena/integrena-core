"""Signal-workflow stream dispatch mode handler with raw audit and late-signal recording."""

from __future__ import annotations

from collections.abc import Sequence

import structlog
from temporalio.exceptions import TemporalError
from temporalio.service import RPCError

from audit import RawEventAuditRepositoryPort
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from runtime import StreamTriggerSpec
from security import scrub_string_value
from seedwork import JsonDict, ValidationError, generate_id
from storage.ports import ObjectStoragePort
from temporal import StreamCorrelationResolverPort, WorkflowTenantScopePort
from worker.stream_chunking import WorkflowSignalDispatcher, _extract_json_path
from worker.stream_raw_events import (
    build_claim_check_late_payload,
    completed_batch_disposition,
    parse_json_object_bytes,
    partial_nack_disposition,
    persist_stream_raw_event,
)

logger = structlog.get_logger(__name__)


async def handle_signal_workflow_batch(
    *,
    trigger: StreamTriggerSpec,
    messages: Sequence[ReceivedMessage],
    signal_fn: WorkflowSignalDispatcher,
    resolver: StreamCorrelationResolverPort,
    raw_repo: RawEventAuditRepositoryPort,
    object_storage: ObjectStoragePort | None,
    workflow_scope: WorkflowTenantScopePort | None = None,
) -> BatchDisposition:
    """Resolve correlated workflow targets, persist raw audit events, and send Temporal signals."""
    signal_name = trigger.signal_name
    corr_path = trigger.correlation_key_path
    if signal_name is None or corr_path is None:
        raise RuntimeError("SIGNAL_WORKFLOW bridge missing signal_name or correlation_key_path.")

    verdicts: dict[str, ConsumerVerdict] = {}
    for msg in messages:
        ack_token = msg.ack_token
        payload = parse_json_object_bytes(msg.payload_bytes)
        if payload is None:
            logger.error(
                "stream_bridge_malformed_signal_json_rejected",
                trigger_name=trigger.trigger_name,
                topic=msg.topic,
                ack_token=ack_token,
                partition=msg.partition,
                offset=msg.offset,
            )
            verdicts[ack_token] = ConsumerVerdict.REJECT
            continue

        corr_key = _resolve_correlation_key(msg=msg, payload=payload, trigger=trigger)
        if not corr_key:
            logger.error(
                "stream_bridge_signal_missing_correlation_key",
                trigger_name=trigger.trigger_name,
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
        raw_res = await persist_stream_raw_event(
            raw_repo=raw_repo,
            object_storage=object_storage,
            trigger_name=trigger.trigger_name,
            msg=msg,
            payload=payload,
            correlation_id=correlation_id,
            event_type=signal_name,
        )
        if raw_res.is_err:
            raw_err = raw_res.unwrap_err()
            logger.error(
                "stream_bridge_signal_raw_event_persist_failed",
                trigger_name=trigger.trigger_name,
                ack_token=ack_token,
                error_code=raw_err.code,
                error=raw_err.message,
            )
            if isinstance(raw_err, ValidationError):
                verdicts[ack_token] = ConsumerVerdict.REJECT
                continue
            return partial_nack_disposition(verdicts)
        raw_event = raw_res.unwrap()

        target_res = await resolver.resolve_signal_target(
            correlation_key=corr_key,
            payload=payload,
        )
        if target_res.is_err:
            target_err = target_res.unwrap_err()
            logger.error(
                "stream_bridge_signal_correlation_lookup_failed",
                trigger_name=trigger.trigger_name,
                correlation_key=corr_key,
                error_code=target_err.code,
                error=target_err.message,
            )
            return partial_nack_disposition(verdicts)
        target = target_res.unwrap()

        if target is None:
            logger.error(
                "stream_bridge_signal_target_not_found",
                trigger_name=trigger.trigger_name,
                correlation_key=corr_key,
                topic=msg.topic,
                ack_token=ack_token,
                partition=msg.partition,
                offset=msg.offset,
            )
            verdicts[ack_token] = ConsumerVerdict.REJECT
            continue

        late_payload = build_claim_check_late_payload(raw_event=raw_event, payload=payload)
        if target.is_terminal:
            if target.record_id is not None:
                late_res = await resolver.record_late_signal(
                    record_id=target.record_id,
                    payload=late_payload,
                )
                if late_res.is_err:
                    logger.error(
                        "stream_bridge_late_signal_nacked",
                        trigger_name=trigger.trigger_name,
                        record_id=target.record_id,
                        error=late_res.unwrap_err().message,
                    )
                    return partial_nack_disposition(verdicts)
            verdicts[ack_token] = ConsumerVerdict.ACK
            continue

        target_workflow_id = target.workflow_id
        if workflow_scope is not None:
            scoped_res = workflow_scope.format_workflow_id(target_workflow_id)
            if scoped_res.is_err:
                logger.error(
                    "stream_bridge_signal_target_scope_rejected",
                    trigger_name=trigger.trigger_name,
                    workflow_id=target_workflow_id,
                    error=scoped_res.unwrap_err().message,
                )
                verdicts[ack_token] = ConsumerVerdict.REJECT
                continue
            target_workflow_id = scoped_res.unwrap()

        signal_payload: JsonDict = {
            "raw_event_id": raw_event.id,
            "correlation_id": correlation_id,
            "correlation_key": corr_key,
            "endpoint_slug": msg.topic,
            "event_name": signal_name,
            "bronze_uri": raw_event.bronze_uri,
        }
        try:
            delivered = await signal_fn(target_workflow_id, signal_name, signal_payload)
        except (TimeoutError, TemporalError, RPCError, ConnectionError, OSError) as exc:
            logger.exception(
                "stream_bridge_signal_delivery_failed",
                trigger_name=trigger.trigger_name,
                workflow_id=target.workflow_id,
                signal_name=signal_name,
                error=scrub_string_value(str(exc)),
            )
            return partial_nack_disposition(verdicts)

        if not delivered and target.record_id is not None:
            late_res = await resolver.record_late_signal(
                record_id=target.record_id,
                payload=late_payload,
            )
            if late_res.is_err:
                logger.error(
                    "stream_bridge_late_signal_nacked",
                    trigger_name=trigger.trigger_name,
                    record_id=target.record_id,
                    error=late_res.unwrap_err().message,
                )
                return partial_nack_disposition(verdicts)
        verdicts[ack_token] = ConsumerVerdict.ACK

    return completed_batch_disposition(verdicts)


def _resolve_correlation_key(
    *,
    msg: ReceivedMessage,
    payload: JsonDict,
    trigger: StreamTriggerSpec,
) -> str | None:
    if trigger.correlation_key_path is None:
        return None
    corr_key = _extract_json_path(payload, trigger.correlation_key_path)
    if not corr_key:
        for fallback_path in trigger.fallback_correlation_key_paths:
            corr_key = _extract_json_path(payload, fallback_path)
            if corr_key:
                break
    if not corr_key and msg.key and msg.key.strip():
        corr_key = msg.key.strip()
    return corr_key


__all__ = ["handle_signal_workflow_batch"]
