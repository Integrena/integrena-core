"""Raw-event Claim-Check persistence and disposition helpers for TemporalStreamBridge."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

import structlog
from sqlalchemy.exc import SQLAlchemyError

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
)
from database import DatabaseError
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from seedwork import DomainError, JsonDict, Result, TransientError
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


async def persist_stream_raw_event(
    *,
    raw_repo: RawEventAuditRepositoryPort,
    object_storage: ObjectStoragePort | None,
    trigger_name: str,
    msg: ReceivedMessage,
    payload: JsonDict,
    correlation_id: str,
    event_type: str,
) -> Result[RawEventAudit, DomainError]:
    """Deduplicate, Claim-Check spill if oversized, and persist a raw stream event audit record."""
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
            trigger_name=trigger_name,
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
        if object_storage is None:
            return Result.fail(
                TransientError(
                    code="OBJECT_STORAGE_REQUIRED",
                    message="Payload exceeds inline JSONB limit and no ObjectStoragePort is configured.",
                    remediation_hint="Inject ObjectStoragePort into TemporalStreamBridge.",
                )
            )
        msg_id_suffix = hashlib.sha256(msg.message_id.encode("utf-8")).hexdigest()[:12]
        key = f"bronze/stream/{trigger_name}/{digest[:16]}_{msg_id_suffix}.json"
        put_res = await object_storage.put_bytes(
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
            trigger_name=trigger_name,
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


def partial_nack_disposition(verdicts: dict[str, ConsumerVerdict]) -> BatchDisposition:
    if not verdicts:
        return BatchDisposition.nack_all()
    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.NACK,
        overrides=verdicts,
    )


def completed_batch_disposition(verdicts: dict[str, ConsumerVerdict]) -> BatchDisposition:
    rejected = {
        token: verdict for token, verdict in verdicts.items() if verdict is ConsumerVerdict.REJECT
    }
    if not rejected:
        return BatchDisposition.ack_all()
    return BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.ACK,
        overrides=rejected,
    )


def build_claim_check_late_payload(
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


def parse_json_object_bytes(raw_bytes: bytes) -> JsonDict | None:
    try:
        parsed: object = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(parsed, dict):
        return None
    return {str(k): v for k, v in parsed.items()}


__all__ = [
    "build_claim_check_late_payload",
    "completed_batch_disposition",
    "parse_json_object_bytes",
    "partial_nack_disposition",
    "persist_stream_raw_event",
]
