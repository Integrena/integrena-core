"""Hurricane-safe AMI Storm Outage micro-batch processor (zero per-meter Temporal starts)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime

import structlog

from canonical import (
    MeterAssetRepositoryPort,
    OutageEvent,
    OutageRecord,
    OutageRepositoryPort,
    OutageSeverity,
    OutageStatus,
)
from connectors.ports import OmsPublisherPort
from energy.contracts import StormMicroBatchStats
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage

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


def _optional_bounded_str(payload: dict[str, object], key: str, *, max_len: int) -> str | None:
    raw = payload.get(key)
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError(f"{key} must be a string")
    if _CONTROL_CHAR_RE.search(raw):
        raise ValueError(f"{key} contains forbidden control/NUL characters")
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        raise ValueError(f"{key} exceeds max length of {max_len} characters")
    return cleaned or None


def _required_bounded_str(payload: dict[str, object], key: str, *, max_len: int) -> str:
    raw = payload.get(key)
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{key} must be a non-empty string")
    if _CONTROL_CHAR_RE.search(raw):
        raise ValueError(f"{key} contains forbidden control/NUL characters")
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        raise ValueError(f"{key} exceeds max length of {max_len} characters")
    return cleaned


def parse_outage_event_bytes(payload_bytes: bytes) -> OutageEvent:
    """Parse and strictly validate a JSON-encoded OutageEvent message within DB schema limits."""
    decoded = json.loads(payload_bytes.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError("OutageEvent payload must be a JSON object")

    external_outage_id = _required_bounded_str(
        decoded, "external_outage_id", max_len=_MAX_ID_LENGTH
    )
    meter_serial = _required_bounded_str(decoded, "meter_serial", max_len=_MAX_ID_LENGTH)
    hes_vendor = _required_bounded_str(decoded, "hes_vendor", max_len=_MAX_VENDOR_LENGTH).lower()
    raw_ts = _required_bounded_str(decoded, "detected_at_utc", max_len=_MAX_ID_LENGTH)
    detected_at = datetime.fromisoformat(raw_ts)
    if detected_at.tzinfo is None or detected_at.utcoffset() is None:
        raise ValueError("detected_at_utc must be timezone-aware UTC")

    raw_severity = _required_bounded_str(decoded, "severity", max_len=32).upper()
    severity = OutageSeverity(raw_severity)

    return OutageEvent(
        external_outage_id=external_outage_id,
        meter_serial=meter_serial,
        hes_vendor=hes_vendor,
        detected_at_utc=detected_at.astimezone(UTC),
        severity=severity,
        service_point_id=_optional_bounded_str(decoded, "service_point_id", max_len=_MAX_ID_LENGTH),
        transformer_id=_optional_bounded_str(decoded, "transformer_id", max_len=_MAX_ID_LENGTH),
        feeder_id=_optional_bounded_str(decoded, "feeder_id", max_len=_MAX_ID_LENGTH),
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


class StormOutageMicroBatchProcessor:
    """High-throughput EventBus BatchMessageHandler for ``energy.outages.realtime``.

    Handles 500,000+ hurricane Last-Gasp telemetry events without per-meter Temporal starts:
    1. Strictly validates JSON & DB field bounds; poison pills get per-message ``REJECT`` (-> DLQ).
    2. Deduplicates same-batch ``external_outage_id`` bursts (preventing PG SQLSTATE 21000 livelocks).
    3. Batch-enriches missing grid topology in ONE single ``get_current_by_serials`` query (zero N+1).
    4. Bulk-upserts in one round-trip with ``COALESCE`` & monotonic severity.
    5. Publishes ONLY ``OPEN`` outages grouped to OMS (never re-alerting ``RESTORED``/``ESCALATED``).
    """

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
        self._last_batch_stats = StormMicroBatchStats(0, 0, 0, 0, 0)
        self._total_received = 0
        self._total_upserted = 0
        self._total_published = 0
        self._total_rejected = 0
        self._total_nacked = 0

    @property
    def last_batch_stats(self) -> StormMicroBatchStats:
        return self._last_batch_stats

    @property
    def cumulative_stats(self) -> StormMicroBatchStats:
        return StormMicroBatchStats(
            received_count=self._total_received,
            upserted_count=self._total_upserted,
            published_count=self._total_published,
            rejected_count=self._total_rejected,
            nacked_count=self._total_nacked,
        )

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        """Process one micro-batch of inbound outage messages."""
        if not messages:
            self._last_batch_stats = StormMicroBatchStats(0, 0, 0, 0, 0)
            return BatchDisposition.ack_all()

        rejected_overrides: dict[tuple[int, int], ConsumerVerdict] = {}
        parsed_events: list[OutageEvent] = []

        for msg in messages:
            try:
                parsed_events.append(parse_outage_event_bytes(msg.payload_bytes))
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as exc:
                logger.error(
                    "storm_outage_payload_rejected",
                    message_id=msg.message_id,
                    topic=msg.topic,
                    error=str(exc),
                )
                rejected_overrides[(msg.partition, msg.offset)] = ConsumerVerdict.REJECT

        if not parsed_events:
            self._record_stats(
                received=len(messages),
                upserted=0,
                published=0,
                rejected=len(rejected_overrides),
                nacked=0,
            )
            return BatchDisposition.with_overrides(
                default_verdict=ConsumerVerdict.ACK,
                overrides=rejected_overrides,
            )

        deduped_events = _deduplicate_events(parsed_events)
        serials_needing_topology = sorted(
            {
                ev.meter_serial
                for ev in deduped_events
                if ev.service_point_id is None or ev.transformer_id is None or ev.feeder_id is None
            }
        )
        asset_map = (
            await self._meter_asset_repo.get_current_by_serials(serials_needing_topology)
            if serials_needing_topology
            else {}
        )

        records: list[OutageRecord] = []
        for event in deduped_events:
            asset = asset_map.get(event.meter_serial)
            enriched = (
                OutageEvent(
                    external_outage_id=event.external_outage_id,
                    meter_serial=event.meter_serial,
                    hes_vendor=event.hes_vendor,
                    detected_at_utc=event.detected_at_utc,
                    severity=event.severity,
                    service_point_id=event.service_point_id or asset.service_point_id,
                    transformer_id=event.transformer_id or asset.transformer_id,
                    feeder_id=event.feeder_id or asset.feeder_id,
                )
                if asset is not None
                else event
            )
            records.append(OutageRecord.open_from_event(enriched))

        persisted_list: list[OutageRecord] = []
        for idx in range(0, len(records), _UPSERT_CHUNK_SIZE):
            chunk = records[idx : idx + _UPSERT_CHUNK_SIZE]
            upsert_res = await self._outage_repo.bulk_upsert(chunk)
            if upsert_res.is_err:
                err = upsert_res.unwrap_err()
                logger.error(
                    "storm_outage_bulk_upsert_failed",
                    batch_size=len(chunk),
                    error_code=err.code,
                    error=err.message,
                )
                self._record_stats(
                    received=len(messages),
                    upserted=len(persisted_list),
                    published=0,
                    rejected=0,
                    nacked=len(messages),
                )
                return BatchDisposition.nack_all()
            persisted_list.extend(upsert_res.unwrap())

        persisted = tuple(persisted_list)
        # Only alert OMS for active OPEN outages — never re-alert RESTORED/ESCALATED duplicates.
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
        # Batch unmapped single-meter outages into bounded OMS chunks to preserve <1-5s storm SLA.
        unmapped_singles.sort(key=lambda r: r.external_outage_id)
        for start in range(0, len(unmapped_singles), _UNMAPPED_OMS_CHUNK_SIZE):
            single_chunk = tuple(unmapped_singles[start : start + _UNMAPPED_OMS_CHUNK_SIZE])
            publish_work.append(("singles", None, single_chunk))

        sem = asyncio.Semaphore(_OMS_PUBLISH_CONCURRENCY)

        async def _publish_one(
            group_key: str, cluster_ref: str | None, batch_records: tuple[OutageRecord, ...]
        ) -> tuple[bool, int]:
            async with sem:
                pub_res = await self._oms_publisher.publish_outages(
                    batch_records,
                    idempotency_key=_deterministic_group_idempotency_key(group_key, batch_records),
                    cluster_ref_id=cluster_ref,
                )
                if pub_res.is_err:
                    err = pub_res.unwrap_err()
                    logger.error(
                        "storm_outage_oms_publish_failed",
                        group_key=group_key,
                        group_size=len(batch_records),
                        error_code=err.code,
                        error=err.message,
                    )
                    return (False, 0)
                return (True, pub_res.unwrap().published_count)

        outcomes = (
            await asyncio.gather(*(_publish_one(gk, cref, recs) for gk, cref, recs in publish_work))
            if publish_work
            else []
        )
        published_count = sum(cnt for ok, cnt in outcomes if ok)
        if any(not ok for ok, _ in outcomes):
            self._record_stats(
                received=len(messages),
                upserted=len(persisted),
                published=published_count,
                rejected=0,
                nacked=len(messages),
            )
            return BatchDisposition.nack_all()

        self._record_stats(
            received=len(messages),
            upserted=len(persisted),
            published=published_count,
            rejected=len(rejected_overrides),
            nacked=0,
        )
        logger.info(
            "storm_outage_micro_batch_processed",
            received_count=len(messages),
            upserted_count=len(persisted),
            published_count=published_count,
            rejected_count=len(rejected_overrides),
        )
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK,
            overrides=rejected_overrides,
        )

    def _record_stats(
        self, *, received: int, upserted: int, published: int, rejected: int, nacked: int
    ) -> None:
        self._last_batch_stats = StormMicroBatchStats(
            received_count=received,
            upserted_count=upserted,
            published_count=published,
            rejected_count=rejected,
            nacked_count=nacked,
        )
        self._total_received += received
        self._total_upserted += upserted
        self._total_published += published
        self._total_rejected += rejected
        self._total_nacked += nacked
