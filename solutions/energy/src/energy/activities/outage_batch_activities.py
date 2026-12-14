"""Critical-tier Temporal activity for micro-batched real-time outage telemetry ingestion."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime

import structlog
from temporalio import activity

from canonical import (
    MeterAssetRepositoryPort,
    OutageEvent,
    OutageRecord,
    OutageRepositoryPort,
    OutageSeverity,
    OutageStatus,
)
from connectors.ports import OmsPublisherPort
from energy.activities._errors import raise_for_domain_error
from energy.contracts import ACTIVITY_PROCESS_OUTAGE_BATCH
from seedwork import DomainError, Result, ValidationError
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
_OMS_PUBLISH_CONCURRENCY = 16
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")

_SEVERITY_RANK: dict[OutageSeverity, int] = {
    OutageSeverity.SINGLE_METER: 1,
    OutageSeverity.TRANSFORMER: 2,
    OutageSeverity.FEEDER: 3,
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


def parse_outage_event_bytes(payload_bytes: bytes) -> Result[OutageEvent, ValidationError]:
    """Parse and strictly validate a JSON-encoded OutageEvent message within DB schema limits."""
    try:
        decoded = json.loads(payload_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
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
                message="OutageEvent payload must be a JSON object",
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

    sev_res = _required_bounded_str(decoded, "severity", max_len=32)
    if sev_res.is_err:
        return Result.fail(sev_res.unwrap_err())
    try:
        severity = OutageSeverity(sev_res.unwrap().upper())
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_OUTAGE_PAYLOAD",
                message=f"Unsupported outage severity: {sev_res.unwrap()}",
            )
        )

    sp_res = _optional_bounded_str(decoded, "service_point_id", max_len=_MAX_ID_LENGTH)
    if sp_res.is_err:
        return Result.fail(sp_res.unwrap_err())
    tx_res = _optional_bounded_str(decoded, "transformer_id", max_len=_MAX_ID_LENGTH)
    if tx_res.is_err:
        return Result.fail(tx_res.unwrap_err())
    fdr_res = _optional_bounded_str(decoded, "feeder_id", max_len=_MAX_ID_LENGTH)
    if fdr_res.is_err:
        return Result.fail(fdr_res.unwrap_err())

    return Result.ok(
        OutageEvent(
            external_outage_id=ext_res.unwrap(),
            meter_serial=serial_res.unwrap(),
            hes_vendor=vendor_res.unwrap().lower(),
            detected_at_utc=detected_at.astimezone(UTC),
            severity=severity,
            service_point_id=sp_res.unwrap(),
            transformer_id=tx_res.unwrap(),
            feeder_id=fdr_res.unwrap(),
        )
    )


def _deduplicate_events(events: Sequence[OutageEvent]) -> list[OutageEvent]:
    """Merge duplicate external_outage_id messages inside one micro-batch before DB upsert."""
    merged: dict[str, OutageEvent] = {}
    for ev in events:
        existing = merged.get(ev.external_outage_id)
        if existing is None:
            merged[ev.external_outage_id] = ev
            continue
        higher_sev = (
            ev.severity
            if _SEVERITY_RANK[ev.severity] > _SEVERITY_RANK[existing.severity]
            else existing.severity
        )
        merged[ev.external_outage_id] = OutageEvent(
            external_outage_id=existing.external_outage_id,
            meter_serial=existing.meter_serial,
            hes_vendor=existing.hes_vendor,
            detected_at_utc=min(existing.detected_at_utc, ev.detected_at_utc),
            severity=higher_sev,
            service_point_id=ev.service_point_id or existing.service_point_id,
            transformer_id=ev.transformer_id or existing.transformer_id,
            feeder_id=ev.feeder_id or existing.feeder_id,
        )
    return list(merged.values())


def _group_outage_key(record: OutageRecord) -> tuple[str, str | None]:
    if record.feeder_id and record.feeder_id.strip():
        feeder = record.feeder_id.strip()
        return (f"feeder:{feeder}", feeder)
    if record.transformer_id and record.transformer_id.strip():
        xfmr = record.transformer_id.strip()
        return (f"xfmr:{xfmr}", xfmr)
    return (f"single:{record.external_outage_id}", None)


def _deterministic_group_idempotency_key(group_key: str, records: Sequence[OutageRecord]) -> str:
    joined_ids = ",".join(sorted(r.external_outage_id for r in records))
    digest = hashlib.sha256(f"{group_key}:{joined_ids}".encode()).hexdigest()[:24]
    return f"oms:rt:{group_key}:{digest}"


class OutageBatchActivities:
    """Stateless critical-lane activity adapter for bulk outage ingestion and OMS fan-out."""

    def __init__(
        self,
        *,
        meter_asset_repo: MeterAssetRepositoryPort,
        outage_repo: OutageRepositoryPort,
        oms_publisher: OmsPublisherPort,
    ) -> None:
        self._meter_asset_repo = meter_asset_repo
        self._outage_repo = outage_repo
        self._oms_publisher = oms_publisher

    @activity_tier(ActivityQueueTarget.CRITICAL)
    @activity.defn(name=ACTIVITY_PROCESS_OUTAGE_BATCH)
    async def process_outage_batch(
        self, cmd: StreamBatchWorkflowInput
    ) -> StreamBatchWorkflowOutcome:
        """Temporal activity entrypoint executing one micro-batched outage ingestion step."""
        outcome, domain_err = await self._execute_batch(cmd.messages)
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
        self, messages: Sequence[StreamBatchMessageDto]
    ) -> StreamBatchWorkflowOutcome:
        """Validate, deduplicate, enrich, bulk-upsert, and fan-out one outage micro-batch."""
        outcome, _ = await self._execute_batch(messages)
        return outcome

    async def _execute_batch(
        self, messages: Sequence[StreamBatchMessageDto]
    ) -> tuple[StreamBatchWorkflowOutcome, DomainError | None]:
        if not messages:
            return (StreamBatchWorkflowOutcome(received_count=0, processed_count=0), None)

        rejected: list[StreamMessageCoordinateDto] = []
        parsed_events: list[OutageEvent] = []

        for msg in messages:
            try:
                raw_bytes = msg.decode_payload_bytes()
            except ValueError as exc:
                logger.error(
                    "outage_telemetry_payload_rejected",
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
                    message_id=msg.message_id,
                    topic=msg.topic,
                    error_code=err.code,
                    error=err.message,
                )
                rejected.append(
                    StreamMessageCoordinateDto(partition=msg.partition, offset=msg.offset)
                )
                continue
            parsed_events.append(parsed_res.unwrap())

        rejected_tuple = tuple(rejected)
        if not parsed_events:
            return (
                StreamBatchWorkflowOutcome(
                    received_count=len(messages),
                    processed_count=0,
                    rejected_coordinates=rejected_tuple,
                ),
                None,
            )

        deduped_events = _deduplicate_events(parsed_events)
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

        records: list[OutageRecord] = []
        for event in deduped_events:
            topo = topology_map.get(event.meter_serial)
            enriched = (
                OutageEvent(
                    external_outage_id=event.external_outage_id,
                    meter_serial=event.meter_serial,
                    hes_vendor=event.hes_vendor,
                    detected_at_utc=event.detected_at_utc,
                    severity=event.severity,
                    service_point_id=event.service_point_id or topo.service_point_code,
                    transformer_id=event.transformer_id or topo.transformer_id,
                    feeder_id=event.feeder_id or topo.feeder_id,
                )
                if topo is not None
                else event
            )
            records.append(OutageRecord.open_from_event(enriched))

        persisted_list: list[OutageRecord] = []
        for idx in range(0, len(records), _UPSERT_CHUNK_SIZE):
            if activity.in_activity():
                activity.heartbeat(f"upsert:{idx}/{len(records)}")
            chunk = records[idx : idx + _UPSERT_CHUNK_SIZE]
            upsert_res = await self._outage_repo.bulk_upsert(chunk)
            if upsert_res.is_err:
                upsert_err = upsert_res.unwrap_err()
                logger.error(
                    "outage_telemetry_bulk_upsert_failed",
                    batch_size=len(chunk),
                    error_code=upsert_err.code,
                    error=upsert_err.message,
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
        open_outages = [rec for rec in persisted if rec.status is OutageStatus.OPEN]

        grouped: dict[str, list[OutageRecord]] = defaultdict(list)
        cluster_refs: dict[str, str | None] = {}
        unmapped_singles: list[OutageRecord] = []
        for rec in open_outages:
            group_key, cluster_ref = _group_outage_key(rec)
            if cluster_ref is None:
                unmapped_singles.append(rec)
            else:
                grouped[group_key].append(rec)
                cluster_refs[group_key] = cluster_ref

        publish_work: list[tuple[str, str | None, tuple[OutageRecord, ...]]] = [
            (
                group_key,
                cluster_refs[group_key],
                tuple(sorted(group_records, key=lambda r: r.external_outage_id)),
            )
            for group_key, group_records in sorted(grouped.items())
        ]
        unmapped_singles.sort(key=lambda r: r.external_outage_id)
        for start in range(0, len(unmapped_singles), _UNMAPPED_OMS_CHUNK_SIZE):
            single_chunk = tuple(unmapped_singles[start : start + _UNMAPPED_OMS_CHUNK_SIZE])
            publish_work.append(("singles", None, single_chunk))

        if activity.in_activity():
            activity.heartbeat(f"oms_publish:{len(publish_work)}")

        sem = asyncio.Semaphore(_OMS_PUBLISH_CONCURRENCY)

        completed_groups = 0
        total_groups = len(publish_work)

        async def _publish_one(
            group_key: str, cluster_ref: str | None, batch_records: tuple[OutageRecord, ...]
        ) -> tuple[DomainError | None, int]:
            nonlocal completed_groups
            async with sem:
                pub_res = await self._oms_publisher.publish_outages(
                    batch_records,
                    idempotency_key=_deterministic_group_idempotency_key(group_key, batch_records),
                    cluster_ref_id=cluster_ref,
                )
                completed_groups += 1
                if activity.in_activity():
                    activity.heartbeat(f"oms_publish:{completed_groups}/{total_groups}")
                if pub_res.is_err:
                    err = pub_res.unwrap_err()
                    logger.error(
                        "outage_telemetry_oms_publish_failed",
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

        logger.info(
            "outage_telemetry_micro_batch_processed",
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
