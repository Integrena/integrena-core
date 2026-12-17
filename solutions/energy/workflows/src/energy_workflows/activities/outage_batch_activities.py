"""Critical-tier Temporal activity for micro-batched real-time outage telemetry ingestion."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import structlog
from temporalio import activity

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from energy_canonical import (
    InboundMeterEvent,
    MeterAssetRepositoryPort,
    MeterEvent,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy_connectors.ports import OmsPublisherPort
from energy_workflows.activities._errors import raise_for_domain_error
from energy_workflows.contracts import ACTIVITY_PROCESS_OUTAGE_BATCH
from security import scrub_json_dict
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    JsonValue,
    ReadOnlyJsonValue,
    Result,
    ValidationError,
    unfreeze_json_mapping,
)
from storage import (
    ObjectStoragePort,
    StorageLayer,
)
from temporal import (
    ActivityQueueTarget,
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamMessageCoordinateDto,
    activity_tier,
    raise_temporal_retryable_error,
)

logger = structlog.get_logger(__name__)

_MAX_ID_LENGTH = 128
_MAX_VENDOR_LENGTH = 64
_UPSERT_CHUNK_SIZE = 1000
_UNMAPPED_OMS_CHUNK_SIZE = 100
_STORAGE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_storage_segment(raw: str, fallback: str) -> str:
    cleaned = _STORAGE_SEGMENT_RE.sub("_", raw.strip()).strip("._-")
    return cleaned[:120] if cleaned else fallback


_OMS_PUBLISH_CONCURRENCY = 16
_RAW_AUDIT_INLINE_BUDGET_BYTES = INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES - 8_192
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")

_SEVERITY_RANK: dict[MeterEventSeverity, int] = {
    MeterEventSeverity.SINGLE_METER: 1,
    MeterEventSeverity.TRANSFORMER: 2,
    MeterEventSeverity.FEEDER: 3,
}


def _optional_bounded_str(
    payload: dict[str, object], key: str, *, max_len: int
) -> Result[str | None, ValidationError]:
    raw = payload.get(key)
    if raw is None:
        return Result.ok(None)
    if not isinstance(raw, str):
        return Result.fail(
            ValidationError(code="INVALID_OUTAGE_PAYLOAD", message=f"{key} must be a string")
        )
    if _CONTROL_CHAR_RE.search(raw):
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} contains forbidden control/NUL characters",
            )
        )
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} exceeds max length of {max_len} characters",
            )
        )
    return Result.ok(cleaned or None)


def _required_bounded_str(
    payload: dict[str, object], key: str, *, max_len: int
) -> Result[str, ValidationError]:
    raw = payload.get(key)
    if not isinstance(raw, str) or not raw.strip():
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} must be a non-empty string",
            )
        )
    if _CONTROL_CHAR_RE.search(raw):
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} contains forbidden control/NUL characters",
            )
        )
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"{key} exceeds max length of {max_len} characters",
            )
        )
    return Result.ok(cleaned)


def _reject_non_standard_json_constant(token: str) -> object:
    raise ValueError(f"Non-standard JSON numeric constant '{token}' is forbidden")


def _contains_nul_byte(value: object) -> bool:
    if isinstance(value, str):
        return "\x00" in value
    if isinstance(value, dict):
        return any(_contains_nul_byte(k) or _contains_nul_byte(v) for k, v in value.items())
    if isinstance(value, list):
        return any(_contains_nul_byte(item) for item in value)
    return False


def parse_outage_event_bytes(payload_bytes: bytes) -> Result[InboundMeterEvent, ValidationError]:
    """Parse and strictly validate a JSON-encoded Last-Gasp outage payload into InboundMeterEvent."""
    try:
        decoded = json.loads(
            payload_bytes.decode("utf-8"),
            parse_constant=_reject_non_standard_json_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, ValueError) as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"Invalid UTF-8 or JSON outage payload: {exc}",
            )
        )
    if not isinstance(decoded, dict):
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message="InboundMeterEvent payload must be a JSON object",
            )
        )

    ext_res = _required_bounded_str(decoded, "external_outage_id", max_len=_MAX_ID_LENGTH)
    if ext_res.is_err:
        return Result.fail(ext_res.unwrap_err())
    serial_res = _required_bounded_str(decoded, "meter_serial", max_len=_MAX_ID_LENGTH)
    if serial_res.is_err:
        return Result.fail(serial_res.unwrap_err())
    vendor_res = _required_bounded_str(decoded, "hes_vendor", max_len=_MAX_VENDOR_LENGTH)
    if vendor_res.is_err:
        return Result.fail(vendor_res.unwrap_err())
    ts_res = _required_bounded_str(decoded, "detected_at_utc", max_len=_MAX_ID_LENGTH)
    if ts_res.is_err:
        return Result.fail(ts_res.unwrap_err())
    try:
        detected_at = datetime.fromisoformat(ts_res.unwrap())
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"detected_at_utc is not valid ISO-8601: {exc}",
            )
        )
    if detected_at.tzinfo is None or detected_at.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message="detected_at_utc must be timezone-aware UTC",
            )
        )

    cat_res = _optional_bounded_str(decoded, "event_category", max_len=32)
    if cat_res.is_err:
        return Result.fail(cat_res.unwrap_err())
    raw_cat = cat_res.unwrap()
    if raw_cat is not None and raw_cat.upper() != MeterEventCategory.OUTAGE.value:
        return Result.fail(
            ValidationError(
                code="NON_OUTAGE_METER_EVENT",
                message=(f"Outage telemetry stream refuses non-OUTAGE event_category '{raw_cat}'."),
            )
        )

    sev_res = _required_bounded_str(decoded, "severity", max_len=32)
    if sev_res.is_err:
        return Result.fail(sev_res.unwrap_err())
    try:
        severity = MeterEventSeverity(sev_res.unwrap().upper())
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"Unsupported outage severity: {sev_res.unwrap()}",
            )
        )

    type_code_res = _optional_bounded_str(decoded, "event_type_code", max_len=64)
    if type_code_res.is_err:
        return Result.fail(type_code_res.unwrap_err())
    sp_res = _optional_bounded_str(decoded, "service_point_id", max_len=_MAX_ID_LENGTH)
    if sp_res.is_err:
        return Result.fail(sp_res.unwrap_err())
    tx_res = _optional_bounded_str(decoded, "transformer_id", max_len=_MAX_ID_LENGTH)
    if tx_res.is_err:
        return Result.fail(tx_res.unwrap_err())
    fdr_res = _optional_bounded_str(decoded, "feeder_id", max_len=_MAX_ID_LENGTH)
    if fdr_res.is_err:
        return Result.fail(fdr_res.unwrap_err())

    raw_details = decoded.get("details_json")
    details_json: JsonDict | None = None
    if raw_details is not None:
        if not isinstance(raw_details, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_OUTAGE_PAYLOAD",
                    message="details_json must be a JSON object when provided",
                )
            )
        if _contains_nul_byte(raw_details):
            return Result.fail(
                ValidationError(
                    code="INVALID_OUTAGE_PAYLOAD",
                    message="details_json contains forbidden NUL characters",
                )
            )
        details_json = raw_details

    return Result.ok(
        InboundMeterEvent(
            external_event_id=ext_res.unwrap(),
            meter_serial=serial_res.unwrap(),
            hes_vendor=vendor_res.unwrap().lower(),
            detected_at_utc=detected_at.astimezone(UTC),
            event_category=MeterEventCategory.OUTAGE,
            event_type_code=type_code_res.unwrap(),
            severity=severity,
            service_point_id=sp_res.unwrap(),
            transformer_id=tx_res.unwrap(),
            feeder_id=fdr_res.unwrap(),
            details_json=details_json,
        )
    )


def _merge_inbound_details(
    existing: Mapping[str, ReadOnlyJsonValue] | None,
    incoming: Mapping[str, ReadOnlyJsonValue] | None,
) -> JsonDict | None:
    if existing is None and incoming is None:
        return None
    if existing is None:
        return unfreeze_json_mapping(incoming) if incoming is not None else None
    if incoming is None:
        return unfreeze_json_mapping(existing)
    merged = unfreeze_json_mapping(existing)
    merged.update(unfreeze_json_mapping(incoming))
    return merged


def _deduplicate_events(
    entries: Sequence[tuple[StreamBatchMessageDto, InboundMeterEvent]],
    *,
    correlation_id: str | None = None,
) -> tuple[list[InboundMeterEvent], list[StreamMessageCoordinateDto]]:
    """Merge duplicate external_event_id messages; quarantine intra-batch identity conflicts."""
    merged: dict[str, InboundMeterEvent] = {}
    conflicting: list[StreamMessageCoordinateDto] = []
    for msg, ev in entries:
        existing = merged.get(ev.external_event_id)
        if existing is None:
            merged[ev.external_event_id] = ev
            continue
        if (
            existing.event_category is not ev.event_category
            or existing.meter_serial != ev.meter_serial
            or existing.hes_vendor != ev.hes_vendor
        ):
            logger.error(
                "outage_telemetry_identity_conflict",
                correlation_id=correlation_id,
                message_id=msg.message_id,
                topic=msg.topic,
                external_event_id=ev.external_event_id,
                existing_meter_serial=existing.meter_serial,
                incoming_meter_serial=ev.meter_serial,
                existing_hes_vendor=existing.hes_vendor,
                incoming_hes_vendor=ev.hes_vendor,
            )
            conflicting.append(
                StreamMessageCoordinateDto(partition=msg.partition, offset=msg.offset)
            )
            continue
        higher_sev = (
            ev.severity
            if _SEVERITY_RANK[ev.severity] > _SEVERITY_RANK[existing.severity]
            else existing.severity
        )
        merged[ev.external_event_id] = InboundMeterEvent(
            external_event_id=existing.external_event_id,
            meter_serial=existing.meter_serial,
            hes_vendor=existing.hes_vendor,
            detected_at_utc=min(existing.detected_at_utc, ev.detected_at_utc),
            event_category=existing.event_category,
            event_type_code=ev.event_type_code or existing.event_type_code,
            severity=higher_sev,
            service_point_id=ev.service_point_id or existing.service_point_id,
            transformer_id=ev.transformer_id or existing.transformer_id,
            feeder_id=ev.feeder_id or existing.feeder_id,
            details_json=_merge_inbound_details(existing.details_json, ev.details_json),
        )
    return list(merged.values()), conflicting


def _group_outage_key(record: MeterEvent) -> tuple[str, str | None]:
    if record.feeder_id and record.feeder_id.strip():
        feeder = record.feeder_id.strip()
        return (f"feeder:{feeder}", feeder)
    if record.transformer_id and record.transformer_id.strip():
        xfmr = record.transformer_id.strip()
        return (f"xfmr:{xfmr}", xfmr)
    return (f"single:{record.external_event_id}", None)


def _deterministic_group_idempotency_key(group_key: str, records: Sequence[MeterEvent]) -> str:
    # Include canonical state so identical cross-batch redeliveries hit ALREADY_DELIVERED
    # while genuine severity or topology upgrades deliver cleanly under a distinct key.
    canonical_members = sorted(
        json.dumps(
            (
                r.external_event_id,
                r.severity.value,
                r.status.value,
                r.event_type_code or "",
                r.service_point_id or "",
                r.transformer_id or "",
                r.feeder_id or "",
                r.detected_at_utc.astimezone(UTC).isoformat(),
            ),
            separators=(",", ":"),
        )
        for r in records
    )
    digest = hashlib.sha256(f"{group_key}:{','.join(canonical_members)}".encode()).hexdigest()[:24]
    candidate = f"oms:rt:{group_key}:{digest}"
    if len(candidate) <= 256:
        return candidate
    group_hash = hashlib.sha256(group_key.encode("utf-8")).hexdigest()[:16]
    return f"oms:rt:{group_key[:180]}:{group_hash}:{digest}"


class OutageBatchActivities:
    """Stateless critical-lane activity adapter for bulk outage ingestion and OMS fan-out."""

    def __init__(
        self,
        *,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        oms_publisher: OmsPublisherPort,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
    ) -> None:
        self._meter_asset_repo = meter_asset_repo
        self._meter_event_repo = meter_event_repo
        self._oms_publisher = oms_publisher
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage

    @activity_tier(ActivityQueueTarget.CRITICAL)
    @activity.defn(name=ACTIVITY_PROCESS_OUTAGE_BATCH)
    async def process_outage_batch(
        self, cmd: StreamBatchWorkflowInput
    ) -> StreamBatchWorkflowOutcome:
        """Temporal activity entrypoint executing one micro-batched outage ingestion step."""
        outcome, domain_err = await self._execute_batch(
            cmd.messages,
            correlation_id=cmd.batch_id,
            source_topic=cmd.source_topic,
        )
        if domain_err is not None:
            raise_for_domain_error(domain_err)
        if outcome.nack_batch:
            raise_temporal_retryable_error(
                code="OUTAGE_BATCH_DELIVERY_FAILED",
                message=outcome.failure_reason
                or "Outage telemetry micro-batch delivery failed; retrying.",
            )
        return outcome

    async def process_batch_messages(
        self,
        messages: Sequence[StreamBatchMessageDto],
        *,
        correlation_id: str | None = None,
        source_topic: str | None = None,
    ) -> StreamBatchWorkflowOutcome:
        """Validate, deduplicate, enrich, bulk-upsert, and fan-out one outage micro-batch."""
        outcome, _ = await self._execute_batch(
            messages,
            correlation_id=correlation_id,
            source_topic=source_topic,
        )
        return outcome

    async def _persist_initial_batch_audit(
        self,
        *,
        correlation_id: str | None,
        source_topic: str,
        source_system: str,
        inbound_events: Sequence[JsonDict],
        received_count: int,
        rejected_count: int,
        received_at_utc: datetime,
    ) -> RawEventAudit | None:
        if self._raw_event_repo is None or not correlation_id:
            return None
        event_type = f"stream:{source_topic}"
        existing = await self._raw_event_repo.get_by_dedup_key(
            source_system=source_system,
            event_type=event_type,
            external_dedup_key=correlation_id,
        )
        if existing is not None:
            return existing

        scrubbed_events: list[JsonValue] = [scrub_json_dict(item) for item in inbound_events]
        full_payload: JsonDict = {
            "topic": source_topic,
            "batchId": correlation_id,
            "receivedCount": received_count,
            "rejectedCount": rejected_count,
            "truncated": False,
            "events": scrubbed_events,
        }
        full_encoded = json.dumps(full_payload, sort_keys=True).encode("utf-8")
        digest = hashlib.sha256(full_encoded).hexdigest()
        payload_bytes = len(full_encoded)

        request_payload_json: JsonDict | None = full_payload
        bronze_uri: str | None = None
        stored_payload_bytes = payload_bytes
        if payload_bytes > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
            if self._object_storage is not None:
                spill_res = await self._object_storage.put_partitioned(
                    layer=StorageLayer.BRONZE,
                    stream_name=_safe_storage_segment(
                        f"outage-stream-{source_system}", "outage-stream"
                    ),
                    batch_id=_safe_storage_segment(correlation_id, digest[:32]),
                    data=full_encoded,
                    extension="json",
                    content_type="application/json",
                    partition_date_utc=received_at_utc,
                )
                if spill_res.is_ok:
                    bronze_uri = spill_res.unwrap()
                    request_payload_json = None
                else:
                    logger.error(
                        "outage_batch_raw_audit_spill_failed",
                        correlation_id=correlation_id,
                        error_code=spill_res.unwrap_err().code,
                    )
            if bronze_uri is None:
                # Fallback bounded summary only when object storage is unavailable/failed
                sample_events: list[JsonValue] = []
                used_bytes = 512
                for scrubbed_item in scrubbed_events:
                    item_bytes = len(json.dumps(scrubbed_item, sort_keys=True).encode("utf-8")) + 2
                    if used_bytes + item_bytes > _RAW_AUDIT_INLINE_BUDGET_BYTES:
                        break
                    sample_events.append(scrubbed_item)
                    used_bytes += item_bytes
                request_payload_json = {
                    "topic": source_topic,
                    "batchId": correlation_id,
                    "receivedCount": received_count,
                    "rejectedCount": rejected_count,
                    "originalPayloadBytes": payload_bytes,
                    "truncated": True,
                    "events": sample_events,
                }
                truncated_encoded = json.dumps(request_payload_json, sort_keys=True).encode("utf-8")
                stored_payload_bytes = len(truncated_encoded)
                logger.error(
                    "outage_batch_raw_audit_truncated_inline",
                    correlation_id=correlation_id,
                    original_payload_bytes=payload_bytes,
                    stored_payload_bytes=stored_payload_bytes,
                    sampled_events=len(sample_events),
                )

        created_res = RawEventAudit.received(
            source_system=source_system,
            event_type=event_type,
            payload_sha256=digest,
            payload_bytes=stored_payload_bytes,
            received_at_utc=received_at_utc,
            external_dedup_key=correlation_id,
            correlation_id=correlation_id,
            http_status_code=202 if inbound_events else 422,
            request_payload_json=request_payload_json,
            bronze_uri=bronze_uri,
        )
        if created_res.is_err:
            logger.error(
                "outage_batch_raw_audit_build_failed",
                correlation_id=correlation_id,
                error_code=created_res.unwrap_err().code,
            )
            return None
        audit_entry = created_res.unwrap()
        save_res = await self._raw_event_repo.save(audit_entry)
        if save_res.is_err:
            err = save_res.unwrap_err()
            if isinstance(err, ConflictError):
                return await self._raw_event_repo.get_by_dedup_key(
                    source_system=source_system,
                    event_type=event_type,
                    external_dedup_key=correlation_id,
                )
            logger.error(
                "outage_batch_raw_audit_save_failed",
                correlation_id=correlation_id,
                error_code=err.code,
                error=err.message,
            )
            return None
        return save_res.unwrap()

    async def _finalize_batch_audit(
        self,
        audit_entry: RawEventAudit | None,
        *,
        correlation_id: str | None,
        received_count: int,
        processed_count: int,
        rejected_count: int,
        published_count: int,
        received_at_utc: datetime,
        failure_error: DomainError | None = None,
    ) -> None:
        if self._raw_event_repo is None or audit_entry is None:
            return
        if audit_entry.status is RawEventStatus.NORMALIZED:
            return
        now_utc = max(datetime.now(UTC), received_at_utc)
        if failure_error is not None:
            if audit_entry.status is RawEventStatus.FAILED:
                return
            response_payload: JsonDict = {
                "status": "FAILED",
                "receivedCount": received_count,
                "processedCount": processed_count,
                "rejectedCount": rejected_count,
                "publishedCount": published_count,
                "errorCode": failure_error.code,
            }
            fail_res = audit_entry.mark_failed(
                error_code=failure_error.code[:64],
                processed_at_utc=now_utc,
                http_status_code=None,
                response_payload_json=response_payload,
            )
            if fail_res.is_err:
                logger.error(
                    "outage_batch_raw_audit_finalize_failed",
                    correlation_id=correlation_id,
                    error_code=fail_res.unwrap_err().code,
                )
                return
            save_res = await self._raw_event_repo.save(fail_res.unwrap())
        else:
            response_payload = {
                "status": "NORMALIZED" if processed_count > 0 else "QUARANTINED",
                "receivedCount": received_count,
                "processedCount": processed_count,
                "rejectedCount": rejected_count,
                "publishedCount": published_count,
            }
            final_res = (
                audit_entry.mark_normalized(
                    processed_at_utc=now_utc,
                    http_status_code=200,
                    response_payload_json=response_payload,
                )
                if processed_count > 0
                else audit_entry.mark_quarantined(
                    reason_code="INVALID_OUTAGE_PAYLOAD",
                    processed_at_utc=now_utc,
                    http_status_code=422,
                    response_payload_json=response_payload,
                )
            )
            if final_res.is_err:
                logger.error(
                    "outage_batch_raw_audit_finalize_failed",
                    correlation_id=correlation_id,
                    error_code=final_res.unwrap_err().code,
                )
                return
            save_res = await self._raw_event_repo.save(final_res.unwrap())

        if save_res.is_err:
            err = save_res.unwrap_err()
            if not isinstance(err, ConflictError):
                logger.error(
                    "outage_batch_raw_audit_update_failed",
                    correlation_id=correlation_id,
                    error_code=err.code,
                    error=err.message,
                )

    async def _execute_batch(
        self,
        messages: Sequence[StreamBatchMessageDto],
        *,
        correlation_id: str | None = None,
        source_topic: str | None = None,
    ) -> tuple[StreamBatchWorkflowOutcome, DomainError | None]:
        if not messages:
            return (StreamBatchWorkflowOutcome(received_count=0, processed_count=0), None)

        received_at_utc = datetime.now(UTC)
        resolved_topic = source_topic or messages[0].topic
        rejected: list[StreamMessageCoordinateDto] = []
        parsed_entries: list[tuple[StreamBatchMessageDto, InboundMeterEvent]] = []
        inbound_event_snapshots: list[JsonDict] = []

        for msg in messages:
            try:
                raw_bytes = msg.decode_payload_bytes()
            except ValueError as exc:
                logger.exception(
                    "outage_telemetry_payload_rejected",
                    correlation_id=correlation_id,
                    message_id=msg.message_id,
                    topic=msg.topic,
                    error=str(exc),
                )
                rejected.append(
                    StreamMessageCoordinateDto(partition=msg.partition, offset=msg.offset)
                )
                continue

            parsed_res = parse_outage_event_bytes(raw_bytes)
            if parsed_res.is_err:
                err = parsed_res.unwrap_err()
                logger.error(
                    "outage_telemetry_payload_rejected",
                    correlation_id=correlation_id,
                    message_id=msg.message_id,
                    topic=msg.topic,
                    error_code=err.code,
                    error=err.message,
                )
                rejected.append(
                    StreamMessageCoordinateDto(partition=msg.partition, offset=msg.offset)
                )
                continue
            ev = parsed_res.unwrap()
            parsed_entries.append((msg, ev))
            inbound_event_snapshots.append(
                {
                    "messageId": msg.message_id,
                    "partition": msg.partition,
                    "offset": msg.offset,
                    "externalEventId": ev.external_event_id,
                    "eventCategory": ev.event_category.value,
                    "eventTypeCode": ev.event_type_code,
                    "meterSerial": ev.meter_serial,
                    "hesVendor": ev.hes_vendor,
                    "severity": ev.severity.value,
                    "detectedAtUtc": ev.detected_at_utc.isoformat(),
                    "servicePointId": ev.service_point_id,
                    "transformerId": ev.transformer_id,
                    "feederId": ev.feeder_id,
                    "detailsJson": (
                        unfreeze_json_mapping(ev.details_json)
                        if ev.details_json is not None
                        else None
                    ),
                }
            )

        if not parsed_entries:
            rejected_tuple = tuple(rejected)
            quarantined_audit = await self._persist_initial_batch_audit(
                correlation_id=correlation_id,
                source_topic=resolved_topic,
                source_system="hes_stream",
                inbound_events=(),
                received_count=len(messages),
                rejected_count=len(rejected_tuple),
                received_at_utc=received_at_utc,
            )
            await self._finalize_batch_audit(
                quarantined_audit,
                correlation_id=correlation_id,
                received_count=len(messages),
                processed_count=0,
                rejected_count=len(rejected_tuple),
                published_count=0,
                received_at_utc=received_at_utc,
            )
            return (
                StreamBatchWorkflowOutcome(
                    received_count=len(messages),
                    processed_count=0,
                    rejected_coordinates=rejected_tuple,
                ),
                None,
            )

        deduped_events, conflict_coords = _deduplicate_events(
            parsed_entries, correlation_id=correlation_id
        )
        rejected.extend(conflict_coords)
        rejected_tuple = tuple(rejected)

        distinct_vendors = sorted({ev.hes_vendor for _, ev in parsed_entries})
        batch_source_system = (
            distinct_vendors[0] if len(distinct_vendors) == 1 else "hes_multi_vendor"
        )
        # Persist RawEventAudit BEFORE OMS fan-out so operators always see inbound payload on OMS failures.
        initial_audit = await self._persist_initial_batch_audit(
            correlation_id=correlation_id,
            source_topic=resolved_topic,
            source_system=batch_source_system,
            inbound_events=inbound_event_snapshots,
            received_count=len(messages),
            rejected_count=len(rejected_tuple),
            received_at_utc=received_at_utc,
        )

        serials_needing_topology = sorted(
            {
                ev.meter_serial
                for ev in deduped_events
                if ev.service_point_id is None or ev.transformer_id is None or ev.feeder_id is None
            }
        )
        topology_map = (
            await self._meter_asset_repo.get_current_topology_by_serials(serials_needing_topology)
            if serials_needing_topology
            else {}
        )

        records: list[MeterEvent] = []
        for event in deduped_events:
            topo = topology_map.get(event.meter_serial)
            enriched = (
                InboundMeterEvent(
                    external_event_id=event.external_event_id,
                    meter_serial=event.meter_serial,
                    hes_vendor=event.hes_vendor,
                    detected_at_utc=event.detected_at_utc,
                    event_category=event.event_category,
                    event_type_code=event.event_type_code,
                    severity=event.severity,
                    service_point_id=event.service_point_id or topo.service_point_code,
                    transformer_id=event.transformer_id or topo.transformer_id,
                    feeder_id=event.feeder_id or topo.feeder_id,
                    details_json=event.details_json,
                )
                if topo is not None
                else event
            )
            event_res = MeterEvent.from_inbound(enriched)
            if event_res.is_err:
                ev_err = event_res.unwrap_err()
                logger.error(
                    "outage_telemetry_meter_event_build_failed",
                    correlation_id=correlation_id,
                    external_event_id=enriched.external_event_id,
                    error_code=ev_err.code,
                    error=ev_err.message,
                )
                await self._finalize_batch_audit(
                    initial_audit,
                    correlation_id=correlation_id,
                    received_count=len(messages),
                    processed_count=0,
                    rejected_count=len(rejected_tuple),
                    published_count=0,
                    received_at_utc=received_at_utc,
                    failure_error=ev_err,
                )
                return (
                    StreamBatchWorkflowOutcome(
                        received_count=len(messages),
                        processed_count=0,
                        nack_batch=True,
                        failure_reason=ev_err.message,
                    ),
                    ev_err,
                )
            records.append(event_res.unwrap())

        persisted_list: list[MeterEvent] = []
        for idx in range(0, len(records), _UPSERT_CHUNK_SIZE):
            if activity.in_activity():
                activity.heartbeat(f"upsert:{idx}/{len(records)}")
            chunk = records[idx : idx + _UPSERT_CHUNK_SIZE]
            upsert_res = await self._meter_event_repo.bulk_upsert(chunk)
            if upsert_res.is_err:
                upsert_err = upsert_res.unwrap_err()
                logger.error(
                    "outage_telemetry_bulk_upsert_failed",
                    correlation_id=correlation_id,
                    batch_size=len(chunk),
                    error_code=upsert_err.code,
                    error=upsert_err.message,
                )
                await self._finalize_batch_audit(
                    initial_audit,
                    correlation_id=correlation_id,
                    received_count=len(messages),
                    processed_count=0,
                    rejected_count=len(rejected_tuple),
                    published_count=0,
                    received_at_utc=received_at_utc,
                    failure_error=upsert_err,
                )
                return (
                    StreamBatchWorkflowOutcome(
                        received_count=len(messages),
                        processed_count=0,
                        nack_batch=True,
                        failure_reason=upsert_err.message,
                    ),
                    upsert_err,
                )
            persisted_list.extend(upsert_res.unwrap())

        persisted = tuple(persisted_list)
        open_outages = [rec for rec in persisted if rec.status is MeterEventStatus.OPEN]

        grouped: dict[str, list[MeterEvent]] = defaultdict(list)
        cluster_refs: dict[str, str | None] = {}
        unmapped_singles: list[MeterEvent] = []
        for rec in open_outages:
            group_key, cluster_ref = _group_outage_key(rec)
            if cluster_ref is None:
                unmapped_singles.append(rec)
            else:
                grouped[group_key].append(rec)
                cluster_refs[group_key] = cluster_ref

        publish_work: list[tuple[str, str | None, tuple[MeterEvent, ...]]] = [
            (
                group_key,
                cluster_refs[group_key],
                tuple(sorted(group_records, key=lambda r: r.external_event_id)),
            )
            for group_key, group_records in sorted(grouped.items())
        ]
        unmapped_singles.sort(key=lambda r: r.external_event_id)
        for start in range(0, len(unmapped_singles), _UNMAPPED_OMS_CHUNK_SIZE):
            single_chunk = tuple(unmapped_singles[start : start + _UNMAPPED_OMS_CHUNK_SIZE])
            publish_work.append(("singles", None, single_chunk))

        if activity.in_activity():
            activity.heartbeat(f"oms_publish:{len(publish_work)}")

        sem = asyncio.Semaphore(_OMS_PUBLISH_CONCURRENCY)

        completed_groups = 0
        total_groups = len(publish_work)

        async def _publish_one(
            group_key: str, cluster_ref: str | None, batch_records: tuple[MeterEvent, ...]
        ) -> tuple[DomainError | None, int]:
            nonlocal completed_groups
            async with sem:
                pub_res = await self._oms_publisher.publish_outages(
                    batch_records,
                    idempotency_key=_deterministic_group_idempotency_key(group_key, batch_records),
                    correlation_id=correlation_id,
                    cluster_ref_id=cluster_ref,
                )
                completed_groups += 1
                if activity.in_activity():
                    activity.heartbeat(f"oms_publish:{completed_groups}/{total_groups}")
                if pub_res.is_err:
                    err = pub_res.unwrap_err()
                    logger.error(
                        "outage_telemetry_oms_publish_failed",
                        correlation_id=correlation_id,
                        group_key=group_key,
                        group_size=len(batch_records),
                        error_code=err.code,
                        error=err.message,
                    )
                    return (err, 0)
                return (None, pub_res.unwrap().published_count)

        outcomes = (
            await asyncio.gather(*(_publish_one(gk, cref, recs) for gk, cref, recs in publish_work))
            if publish_work
            else []
        )
        published_count = sum(cnt for err, cnt in outcomes if err is None)
        first_err = next((err for err, _ in outcomes if err is not None), None)
        if first_err is not None:
            await self._finalize_batch_audit(
                initial_audit,
                correlation_id=correlation_id,
                received_count=len(messages),
                processed_count=len(persisted),
                rejected_count=len(rejected_tuple),
                published_count=published_count,
                received_at_utc=received_at_utc,
                failure_error=first_err,
            )
            return (
                StreamBatchWorkflowOutcome(
                    received_count=len(messages),
                    processed_count=0,
                    nack_batch=True,
                    failure_reason=first_err.message
                    or "OMS delivery failed for one or more outage groups.",
                ),
                first_err,
            )

        await self._finalize_batch_audit(
            initial_audit,
            correlation_id=correlation_id,
            received_count=len(messages),
            processed_count=len(persisted),
            rejected_count=len(rejected_tuple),
            published_count=published_count,
            received_at_utc=received_at_utc,
        )
        logger.info(
            "outage_telemetry_micro_batch_processed",
            correlation_id=correlation_id,
            received_count=len(messages),
            upserted_count=len(persisted),
            published_count=published_count,
            rejected_count=len(rejected_tuple),
        )
        return (
            StreamBatchWorkflowOutcome(
                received_count=len(messages),
                processed_count=len(persisted),
                rejected_coordinates=rejected_tuple,
            ),
            None,
        )
