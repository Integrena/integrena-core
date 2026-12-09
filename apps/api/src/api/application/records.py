"""Application use cases for the Customer Support Data Explorer & 4-Stage Record Pipeline Inspector."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

from ami import SilverQueryFilter, SilverReadingsQueryPort
from api.ports import OpsStorePort, RecordDetailSnapshot
from canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryLedgerEntry,
    DeliveryStatus,
    DomainError,
    GlobalEntityMapEntry,
    JsonDict,
    MeterAsset,
    Result,
    ServiceOrder,
    WorkOrder,
)
from replay import ReplayStage, ReplayTargetType
from strace import TraceLineageItemDTO


class ExplorerEntityType(StrEnum):
    """Supported canonical entity tabs in the Customer Support Data Explorer."""

    METER_ASSET = "meter_asset"
    SERVICE_ORDER = "service_order"
    WORK_ORDER = "work_order"
    SILVER_INTERVAL = "silver_interval"


class PipelineStageStatus(StrEnum):
    """Per-stage pipeline status shown to support teams on every record detail view."""

    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    QUARANTINED = "QUARANTINED"
    IN_FLIGHT = "IN_FLIGHT"
    PENDING = "PENDING"
    SKIPPED = "SKIPPED"


@dataclass(frozen=True)
class ExplorerRecordSummaryDto:
    """Unified summary row rendered in the Data Explorer table across entity tabs."""

    entity_type: ExplorerEntityType
    record_id: str
    primary_key: str
    secondary_key: str | None
    status: str
    source_system: str | None
    correlation_id: str | None
    updated_at_utc: datetime | None
    summary: str
    attributes: JsonDict = field(default_factory=dict)


@dataclass(frozen=True)
class ListRecordsQuery:
    """Co-located CQRS query for paginated Data Explorer listings."""

    entity_type: ExplorerEntityType
    query: str | None = None
    status: str | None = None
    hes_vendor: str | None = None
    batch_id: str | None = None
    obis_code: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class ListRecordsResultDto:
    """Paginated Data Explorer list response."""

    entity_type: ExplorerEntityType
    items: tuple[ExplorerRecordSummaryDto, ...]
    total_count: int


@dataclass(frozen=True)
class RecordStageCardDto:
    """One stage in the horizontal 4-stage pipeline view with direct 1-click Replay target."""

    stage_id: str
    stage_number: int
    label: str
    status: PipelineStageStatus
    summary: str
    timestamp_utc: datetime | None = None
    replay_stage: ReplayStage | None = None
    replay_target_type: ReplayTargetType | None = None
    replay_target_id: str | None = None
    replayable: bool = False
    detail: JsonDict = field(default_factory=dict)


@dataclass(frozen=True)
class GetRecordDetailQuery:
    """Co-located CQRS query for a single record's complete 4-stage pipeline inspection."""

    entity_type: ExplorerEntityType
    record_id: str


@dataclass(frozen=True)
class RecordDetailDto:
    """Full 4-stage pipeline, raw vs normalized diff, GEM crosswalk, and delivery receipts."""

    entity_type: ExplorerEntityType
    record_id: str
    display_title: str
    status: str
    correlation_id: str | None
    updated_at_utc: datetime | None
    normalized_fields: JsonDict
    raw_payload: JsonDict | None
    stages: tuple[RecordStageCardDto, ...]
    gem_crosswalk: tuple[GlobalEntityMapEntry, ...]
    deliveries: tuple[DeliveryLedgerEntry, ...]
    batches: tuple[BatchManifest, ...]
    traces: tuple[TraceLineageItemDTO, ...]


def _meter_to_summary(meter: MeterAsset) -> ExplorerRecordSummaryDto:
    return ExplorerRecordSummaryDto(
        entity_type=ExplorerEntityType.METER_ASSET,
        record_id=meter.id,
        primary_key=meter.meter_serial,
        secondary_key=meter.service_point_id,
        status=meter.status.value,
        source_system=str(meter.hes_vendor),
        correlation_id=None,
        updated_at_utc=meter.effective_from_utc,
        summary=f"{meter.hes_vendor} ({meter.hes_endpoint_key}) · {meter.iana_timezone}",
        attributes={
            "meter_serial": meter.meter_serial,
            "service_point_id": meter.service_point_id,
            "hes_vendor": str(meter.hes_vendor),
            "hes_endpoint_key": meter.hes_endpoint_key,
            "feeder_id": meter.feeder_id,
            "transformer_id": meter.transformer_id,
            "multiplier": str(meter.multiplier),
            "iana_timezone": meter.iana_timezone,
        },
    )


def _service_order_to_summary(order: ServiceOrder) -> ExplorerRecordSummaryDto:
    return ExplorerRecordSummaryDto(
        entity_type=ExplorerEntityType.SERVICE_ORDER,
        record_id=order.id,
        primary_key=order.external_order_id,
        secondary_key=order.meter_serial or order.service_point_id,
        status=order.status.value,
        source_system="cis",
        correlation_id=order.correlation_id,
        updated_at_utc=order.updated_at_utc,
        summary=f"{order.order_type.value} · Service Point {order.service_point_id}",
        attributes={
            "external_order_id": order.external_order_id,
            "order_type": order.order_type.value,
            "service_point_id": order.service_point_id,
            "meter_serial": order.meter_serial,
            "premise_id": order.premise_id,
        },
    )


def _work_order_to_summary(order: WorkOrder) -> ExplorerRecordSummaryDto:
    return ExplorerRecordSummaryDto(
        entity_type=ExplorerEntityType.WORK_ORDER,
        record_id=order.id,
        primary_key=order.external_work_order_id,
        secondary_key=order.meter_serial or order.service_point_id,
        status=order.status.value,
        source_system="erp",
        correlation_id=order.correlation_id,
        updated_at_utc=order.updated_at_utc,
        summary=f"{order.work_type} · Priority {int(order.priority)}",
        attributes={
            "external_work_order_id": order.external_work_order_id,
            "work_type": order.work_type,
            "priority": int(order.priority),
            "service_point_id": order.service_point_id,
            "meter_serial": order.meter_serial,
            "assigned_crew": order.assigned_crew,
        },
    )


def _delivery_stage_card(
    deliveries: tuple[DeliveryLedgerEntry, ...],
    *,
    fallback_batch: BatchManifest | None = None,
) -> RecordStageCardDto:
    if not deliveries:
        if fallback_batch is not None and fallback_batch.silver_uri is not None:
            is_delivered = fallback_batch.status is BatchStatus.DELIVERED
            return RecordStageCardDto(
                stage_id="stage_3_egress",
                stage_number=3,
                label="Downstream Egress",
                status=(
                    PipelineStageStatus.SUCCEEDED if is_delivered else PipelineStageStatus.PENDING
                ),
                summary=(
                    "Delivered Silver batch to downstream MDM."
                    if is_delivered
                    else "Normalized Silver ready for downstream egress."
                ),
                timestamp_utc=fallback_batch.normalized_at_utc,
                replay_stage=ReplayStage.STAGE_3_SILVER_EGRESS,
                replay_target_type=ReplayTargetType.BATCH,
                replay_target_id=fallback_batch.id,
                replayable=True,
                detail={"silver_uri": fallback_batch.silver_uri},
            )
        return RecordStageCardDto(
            stage_id="stage_3_egress",
            stage_number=3,
            label="Downstream Egress",
            status=PipelineStageStatus.PENDING,
            summary="No outbound delivery ledger entries recorded yet.",
            replayable=False,
        )

    failed = next(
        (d for d in deliveries if d.status in (DeliveryStatus.FAILED, DeliveryStatus.RETRYING)),
        None,
    )
    if failed is not None:
        return RecordStageCardDto(
            stage_id="stage_3_egress",
            stage_number=3,
            label="Downstream Egress",
            status=PipelineStageStatus.FAILED,
            summary=(
                f"Delivery to {failed.target_system} failed "
                f"(HTTP {failed.http_status_code or 'N/A'} · {failed.error_code or 'ERROR'})."
            ),
            timestamp_utc=failed.updated_at_utc,
            replay_stage=ReplayStage.STAGE_3_SILVER_EGRESS,
            replay_target_type=ReplayTargetType.RECORD,
            replay_target_id=failed.id,
            replayable=True,
            detail={
                "delivery_id": failed.id,
                "target_system": failed.target_system,
                "http_status_code": failed.http_status_code,
                "error_code": failed.error_code,
                "error_detail": failed.error_detail,
            },
        )

    in_flight = next((d for d in deliveries if d.status is DeliveryStatus.IN_FLIGHT), None)
    if in_flight is not None:
        return RecordStageCardDto(
            stage_id="stage_3_egress",
            stage_number=3,
            label="Downstream Egress",
            status=PipelineStageStatus.IN_FLIGHT,
            summary=f"In-flight delivery to {in_flight.target_system} (attempt {in_flight.attempt_count}).",
            timestamp_utc=in_flight.updated_at_utc,
            replayable=False,
            detail={"delivery_id": in_flight.id, "target_system": in_flight.target_system},
        )

    latest = deliveries[0]
    return RecordStageCardDto(
        stage_id="stage_3_egress",
        stage_number=3,
        label="Downstream Egress",
        status=PipelineStageStatus.SUCCEEDED,
        summary=(
            f"Delivered to {latest.target_system} (ACK {latest.external_ack_id or latest.id})."
        ),
        timestamp_utc=latest.delivered_at_utc or latest.updated_at_utc,
        replayable=False,
        detail={
            "delivery_id": latest.id,
            "target_system": latest.target_system,
            "external_ack_id": latest.external_ack_id,
            "http_status_code": latest.http_status_code,
        },
    )


def _build_record_detail(snapshot: RecordDetailSnapshot) -> RecordDetailDto | None:
    latest_batch = snapshot.batches[0] if snapshot.batches else None
    raw_payload: JsonDict | None = (
        dict(snapshot.raw_event.request_payload_json)
        if snapshot.raw_event is not None and snapshot.raw_event.request_payload_json is not None
        else None
    )

    if snapshot.meter_asset is not None:
        m = snapshot.meter_asset
        normalized: JsonDict = {
            "id": m.id,
            "meter_serial": m.meter_serial,
            "hes_vendor": str(m.hes_vendor),
            "hes_endpoint_key": m.hes_endpoint_key,
            "hes_device_id": m.hes_device_id,
            "service_point_id": m.service_point_id,
            "premise_id": m.premise_id,
            "feeder_id": m.feeder_id,
            "transformer_id": m.transformer_id,
            "iana_timezone": m.iana_timezone,
            "multiplier": str(m.multiplier),
            "register_digits": m.register_digits,
            "is_solar_bidirectional": m.is_solar_bidirectional,
            "status": m.status.value,
            "effective_from_utc": m.effective_from_utc.isoformat(),
        }
        stage0 = RecordStageCardDto(
            stage_id="stage_0_source",
            stage_number=0,
            label="Source / HES Asset",
            status=PipelineStageStatus.SUCCEEDED,
            summary=f"Registered under {m.hes_vendor} ({m.hes_endpoint_key}).",
            timestamp_utc=m.effective_from_utc,
            replay_stage=ReplayStage.STAGE_0_SOURCE_REFETCH,
            replay_target_type=ReplayTargetType.BATCH,
            replay_target_id=latest_batch.id if latest_batch is not None else None,
            replayable=latest_batch is not None,
            detail={"hes_vendor": str(m.hes_vendor), "hes_endpoint_key": m.hes_endpoint_key},
        )
        stage1 = RecordStageCardDto(
            stage_id="stage_1_bronze",
            stage_number=1,
            label="Bronze Raw & Parse",
            status=(
                PipelineStageStatus.FAILED
                if latest_batch is not None and latest_batch.status is BatchStatus.FAILED
                else PipelineStageStatus.SUCCEEDED
                if latest_batch is not None
                else PipelineStageStatus.SKIPPED
            ),
            summary=(
                f"Latest batch {latest_batch.id} ({latest_batch.raw_row_count} raw rows)."
                if latest_batch is not None
                else "No AMI interval batches received yet for this HES vendor."
            ),
            timestamp_utc=latest_batch.received_at_utc if latest_batch is not None else None,
            replay_stage=ReplayStage.STAGE_1_BRONZE_RAW,
            replay_target_type=ReplayTargetType.BATCH,
            replay_target_id=latest_batch.id if latest_batch is not None else None,
            replayable=latest_batch is not None,
            detail={"bronze_uri": latest_batch.bronze_uri} if latest_batch is not None else {},
        )
        has_quarantine = (
            latest_batch is not None
            and latest_batch.quarantined_row_count > 0
            and latest_batch.quarantine_uri is not None
        )
        stage2 = RecordStageCardDto(
            stage_id="stage_2_validation",
            stage_number=2,
            label="Pre-VEE & Quarantine",
            status=(
                PipelineStageStatus.QUARANTINED
                if has_quarantine
                else PipelineStageStatus.SUCCEEDED
                if latest_batch is not None
                else PipelineStageStatus.SKIPPED
            ),
            summary=(
                f"{latest_batch.quarantined_row_count} rows quarantined in {latest_batch.id}."
                if has_quarantine and latest_batch is not None
                else f"{latest_batch.valid_row_count} clean intervals validated."
                if latest_batch is not None
                else "No Pre-VEE interval validation run recorded yet."
            ),
            timestamp_utc=latest_batch.normalized_at_utc if latest_batch is not None else None,
            replay_stage=ReplayStage.STAGE_2_QUARANTINE,
            replay_target_type=ReplayTargetType.BATCH,
            replay_target_id=latest_batch.id
            if has_quarantine and latest_batch is not None
            else None,
            replayable=has_quarantine,
            detail=(
                {"quarantine_uri": latest_batch.quarantine_uri}
                if has_quarantine and latest_batch is not None
                else {}
            ),
        )
        stage3 = _delivery_stage_card(snapshot.deliveries, fallback_batch=latest_batch)
        return RecordDetailDto(
            entity_type=ExplorerEntityType.METER_ASSET,
            record_id=m.id,
            display_title=f"Meter {m.meter_serial}",
            status=m.status.value,
            correlation_id=latest_batch.correlation_id if latest_batch is not None else None,
            updated_at_utc=m.effective_from_utc,
            normalized_fields=normalized,
            raw_payload=raw_payload,
            stages=(stage0, stage1, stage2, stage3),
            gem_crosswalk=snapshot.gem_entries,
            deliveries=snapshot.deliveries,
            batches=snapshot.batches,
            traces=snapshot.traces,
        )

    if snapshot.service_order is not None:
        so = snapshot.service_order
        normalized = {
            "id": so.id,
            "external_order_id": so.external_order_id,
            "service_point_id": so.service_point_id,
            "order_type": so.order_type.value,
            "status": so.status.value,
            "meter_serial": so.meter_serial,
            "premise_id": so.premise_id,
            "correlation_id": so.correlation_id,
            "requested_at_utc": so.requested_at_utc.isoformat(),
            "updated_at_utc": so.updated_at_utc.isoformat(),
            "payload": dict(so.payload),
        }
        stage0 = RecordStageCardDto(
            stage_id="stage_0_source",
            stage_number=0,
            label="Inbound CIS / Webhook",
            status=PipelineStageStatus.SUCCEEDED,
            summary=(
                f"Captured raw event {snapshot.raw_event.id} from {snapshot.raw_event.source_system}."
                if snapshot.raw_event is not None
                else f"Ingested service order {so.external_order_id}."
            ),
            timestamp_utc=(
                snapshot.raw_event.received_at_utc
                if snapshot.raw_event is not None
                else so.requested_at_utc
            ),
            replayable=False,
        )
        stage1 = RecordStageCardDto(
            stage_id="stage_1_normalize",
            stage_number=1,
            label="Canonical Normalization",
            status=PipelineStageStatus.SUCCEEDED,
            summary=f"Normalized {so.order_type.value} for Service Point {so.service_point_id}.",
            timestamp_utc=so.updated_at_utc,
            replayable=False,
        )
        stage2 = RecordStageCardDto(
            stage_id="stage_2_crosswalk",
            stage_number=2,
            label="GEM Parent Crosswalk",
            status=(
                PipelineStageStatus.SUCCEEDED
                if snapshot.gem_entries
                else PipelineStageStatus.PENDING
            ),
            summary=(
                f"Resolved {len(snapshot.gem_entries)} external system ID mapping(s)."
                if snapshot.gem_entries
                else "Awaiting external ERP/CIS crosswalk confirmation."
            ),
            timestamp_utc=so.updated_at_utc,
            replayable=False,
        )
        stage3 = _delivery_stage_card(snapshot.deliveries)
        return RecordDetailDto(
            entity_type=ExplorerEntityType.SERVICE_ORDER,
            record_id=so.id,
            display_title=f"Service Order {so.external_order_id}",
            status=so.status.value,
            correlation_id=so.correlation_id,
            updated_at_utc=so.updated_at_utc,
            normalized_fields=normalized,
            raw_payload=raw_payload or dict(so.payload),
            stages=(stage0, stage1, stage2, stage3),
            gem_crosswalk=snapshot.gem_entries,
            deliveries=snapshot.deliveries,
            batches=snapshot.batches,
            traces=snapshot.traces,
        )

    if snapshot.work_order is None:
        return None
    wo = snapshot.work_order
    normalized = {
        "id": wo.id,
        "external_work_order_id": wo.external_work_order_id,
        "service_point_id": wo.service_point_id,
        "work_type": wo.work_type,
        "status": wo.status.value,
        "priority": int(wo.priority),
        "meter_serial": wo.meter_serial,
        "premise_id": wo.premise_id,
        "assigned_crew": wo.assigned_crew,
        "correlation_id": wo.correlation_id,
        "created_at_utc": wo.created_at_utc.isoformat(),
        "updated_at_utc": wo.updated_at_utc.isoformat(),
        "payload": dict(wo.payload),
    }
    stage0 = RecordStageCardDto(
        stage_id="stage_0_source",
        stage_number=0,
        label="Inbound Field / ERP",
        status=PipelineStageStatus.SUCCEEDED,
        summary=(
            f"Captured raw event {snapshot.raw_event.id} from {snapshot.raw_event.source_system}."
            if snapshot.raw_event is not None
            else f"Ingested work order {wo.external_work_order_id}."
        ),
        timestamp_utc=(
            snapshot.raw_event.received_at_utc
            if snapshot.raw_event is not None
            else wo.created_at_utc
        ),
        replayable=False,
    )
    stage1 = RecordStageCardDto(
        stage_id="stage_1_normalize",
        stage_number=1,
        label="Canonical Normalization",
        status=PipelineStageStatus.SUCCEEDED,
        summary=f"Normalized {wo.work_type} (Priority {int(wo.priority)}).",
        timestamp_utc=wo.updated_at_utc,
        replayable=False,
    )
    stage2 = RecordStageCardDto(
        stage_id="stage_2_crosswalk",
        stage_number=2,
        label="GEM Parent Crosswalk",
        status=(
            PipelineStageStatus.SUCCEEDED if snapshot.gem_entries else PipelineStageStatus.PENDING
        ),
        summary=(
            f"Resolved {len(snapshot.gem_entries)} external system ID mapping(s)."
            if snapshot.gem_entries
            else "Awaiting external ERP/CIS crosswalk confirmation."
        ),
        timestamp_utc=wo.updated_at_utc,
        replayable=False,
    )
    stage3 = _delivery_stage_card(snapshot.deliveries)
    return RecordDetailDto(
        entity_type=ExplorerEntityType.WORK_ORDER,
        record_id=wo.id,
        display_title=f"Work Order {wo.external_work_order_id}",
        status=wo.status.value,
        correlation_id=wo.correlation_id,
        updated_at_utc=wo.updated_at_utc,
        normalized_fields=normalized,
        raw_payload=raw_payload or dict(wo.payload),
        stages=(stage0, stage1, stage2, stage3),
        gem_crosswalk=snapshot.gem_entries,
        deliveries=snapshot.deliveries,
        batches=snapshot.batches,
        traces=snapshot.traces,
    )


class ListRecordsUseCase:
    """Paginated read-only listing across Meters, Service Orders, Work Orders, and Silver Intervals."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        silver_query: SilverReadingsQueryPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._silver_query = silver_query

    async def execute(self, query: ListRecordsQuery) -> Result[ListRecordsResultDto, DomainError]:
        if query.entity_type is ExplorerEntityType.METER_ASSET:
            page = await self._ops_store.list_meter_assets(
                query=query.query,
                hes_vendor=query.hes_vendor,
                status=query.status,
                limit=query.limit,
                offset=query.offset,
            )
            return Result.ok(
                ListRecordsResultDto(
                    entity_type=query.entity_type,
                    items=tuple(_meter_to_summary(item) for item in page.items),
                    total_count=page.total_count,
                )
            )
        if query.entity_type is ExplorerEntityType.SERVICE_ORDER:
            so_page = await self._ops_store.list_service_orders(
                query=query.query,
                status=query.status,
                limit=query.limit,
                offset=query.offset,
            )
            return Result.ok(
                ListRecordsResultDto(
                    entity_type=query.entity_type,
                    items=tuple(_service_order_to_summary(item) for item in so_page.items),
                    total_count=so_page.total_count,
                )
            )
        if query.entity_type is ExplorerEntityType.WORK_ORDER:
            wo_page = await self._ops_store.list_work_orders(
                query=query.query,
                status=query.status,
                limit=query.limit,
                offset=query.offset,
            )
            return Result.ok(
                ListRecordsResultDto(
                    entity_type=query.entity_type,
                    items=tuple(_work_order_to_summary(item) for item in wo_page.items),
                    total_count=wo_page.total_count,
                )
            )

        # Clean Silver Interval Readings queried from Silver Parquet via SilverReadingsQueryPort
        if self._silver_query is None:
            return Result.ok(
                ListRecordsResultDto(
                    entity_type=ExplorerEntityType.SILVER_INTERVAL,
                    items=(),
                    total_count=0,
                )
            )
        silver_uris: tuple[str, ...]
        if query.batch_id and query.batch_id.strip():
            single_batch = await self._ops_store.get_batch_by_id(query.batch_id.strip())
            silver_uris = (
                (single_batch.silver_uri,)
                if single_batch is not None and single_batch.silver_uri is not None
                else ()
            )
        else:
            batches_page = await self._ops_store.list_batches(
                hes_vendor=query.hes_vendor,
                limit=50,
                offset=0,
            )
            silver_uris = tuple(
                b.silver_uri for b in batches_page.items if b.silver_uri is not None
            )
        page_res = await self._silver_query.query_silver_page(
            silver_uris,
            SilverQueryFilter(
                meter_serial=query.query.strip() if query.query and query.query.strip() else None,
                obis_code=query.obis_code,
                source_batch_id=query.batch_id.strip() if query.batch_id else None,
                limit=query.limit,
                offset=query.offset,
            ),
        )
        if page_res.is_err:
            return Result.fail(page_res.unwrap_err())
        silver_page = page_res.unwrap()
        rows_py = silver_page.table.to_pylist()
        items: list[ExplorerRecordSummaryDto] = []
        for row in rows_py:
            meter_serial = str(row.get("meter_serial") or "UNKNOWN")
            obis = str(row.get("obis_code") or "")
            value_val = row.get("value")
            unit_val = str(row.get("unit") or "")
            batch_id = str(row.get("source_batch_id") or "")
            measured_at = row.get("measured_at_utc")
            measured_dt = measured_at if isinstance(measured_at, datetime) else None
            quality = str(row.get("quality_flag") or "VALIDATED")
            source_hes = str(row.get("source_hes") or "ami")
            raw_offset = row.get("raw_byte_offset")
            if isinstance(raw_offset, int) and not isinstance(raw_offset, bool) and raw_offset >= 0:
                row_key = f"off{raw_offset}"
            elif measured_dt is not None:
                row_key = f"ts{int(measured_dt.timestamp() * 1000)}"
            else:
                row_key = obis or "row"
            rec_id = f"{batch_id}:{meter_serial}:{row_key}"
            items.append(
                ExplorerRecordSummaryDto(
                    entity_type=ExplorerEntityType.SILVER_INTERVAL,
                    record_id=rec_id,
                    primary_key=meter_serial,
                    secondary_key=obis or None,
                    status=quality,
                    source_system=source_hes,
                    correlation_id=batch_id or None,
                    updated_at_utc=measured_dt,
                    summary=f"{value_val} {unit_val} ({obis}) · Batch {batch_id}",
                    attributes={
                        "meter_serial": meter_serial,
                        "obis_code": obis,
                        "value": str(value_val) if value_val is not None else None,
                        "raw_value": str(row.get("raw_value"))
                        if row.get("raw_value") is not None
                        else None,
                        "unit": unit_val,
                        "quality_flag": quality,
                        "source_hes": source_hes,
                        "source_batch_id": batch_id,
                        "measured_at_utc": measured_dt.isoformat() if measured_dt else None,
                    },
                )
            )
        return Result.ok(
            ListRecordsResultDto(
                entity_type=ExplorerEntityType.SILVER_INTERVAL,
                items=tuple(items),
                total_count=silver_page.total_count,
            )
        )


def _match_silver_interval_row(
    rows: list[dict[str, object]],
    *,
    row_key: str | None,
) -> dict[str, object] | None:
    if not rows:
        return None
    if not row_key:
        return rows[0]
    if row_key.startswith("off") and row_key[3:].isdigit():
        target_offset = int(row_key[3:])
        for row in rows:
            if row.get("raw_byte_offset") == target_offset:
                return row
    if row_key.startswith("ts") and row_key[2:].isdigit():
        target_ms = int(row_key[2:])
        for row in rows:
            dt = row.get("measured_at_utc")
            if isinstance(dt, datetime) and int(dt.timestamp() * 1000) == target_ms:
                return row
    if row_key.isdigit():
        idx = int(row_key)
        if 0 <= idx < len(rows):
            return rows[idx]
    return rows[0]


class GetRecordDetailUseCase:
    """Returns a unified 4-stage pipeline snapshot + raw/normalized comparison for one record."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        silver_query: SilverReadingsQueryPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._silver_query = silver_query

    async def _get_silver_interval_detail(
        self, record_id: str
    ) -> Result[RecordDetailDto, DomainError]:
        parts = record_id.split(":", 2)
        batch_id = parts[0].strip() if len(parts) >= 1 else ""
        meter_serial = parts[1].strip() if len(parts) >= 2 else ""
        row_key = parts[2].strip() if len(parts) >= 3 else None

        batch = await self._ops_store.get_batch_by_id(batch_id) if batch_id else None
        meter_snapshot = (
            await self._ops_store.get_record_detail_snapshot(
                entity_type=ExplorerEntityType.METER_ASSET.value,
                record_id=meter_serial,
            )
            if meter_serial
            else None
        )

        matched_row: dict[str, object] | None = None
        raw_snippet_payload: JsonDict | None = None
        if (
            batch is not None
            and batch.silver_uri is not None
            and self._silver_query is not None
            and meter_serial
        ):
            table_res = await self._silver_query.query_silver(
                (batch.silver_uri,),
                SilverQueryFilter(
                    meter_serial=meter_serial,
                    source_batch_id=batch.id,
                    limit=500,
                    offset=0,
                ),
            )
            if table_res.is_ok:
                matched_row = _match_silver_interval_row(
                    table_res.unwrap().to_pylist(),
                    row_key=row_key,
                )
            if matched_row is not None:
                raw_off = matched_row.get("raw_byte_offset")
                raw_len = matched_row.get("raw_byte_length")
                if (
                    isinstance(raw_off, int)
                    and not isinstance(raw_off, bool)
                    and isinstance(raw_len, int)
                    and not isinstance(raw_len, bool)
                    and raw_len > 0
                ):
                    snip_res = await self._silver_query.fetch_raw_bronze_snippet(
                        bronze_uri=batch.bronze_uri,
                        raw_byte_offset=raw_off,
                        raw_byte_length=raw_len,
                    )
                    if snip_res.is_ok:
                        raw_snippet_payload = {
                            "bronze_uri": batch.bronze_uri,
                            "raw_byte_offset": raw_off,
                            "raw_byte_length": raw_len,
                            "raw_snippet": snip_res.unwrap(),
                        }

        if batch is None and matched_row is None:
            if meter_snapshot is not None:
                fallback = _build_record_detail(meter_snapshot)
                if fallback is not None:
                    return Result.ok(fallback)
            return Result.fail(
                DomainError(
                    code="RECORD_NOT_FOUND",
                    message=f"Silver interval record '{record_id}' was not found.",
                    remediation_hint="Verify the batch ID and meter serial in Data Explorer.",
                    retryable=False,
                )
            )

        measured_raw = matched_row.get("measured_at_utc") if matched_row else None
        measured_dt = (
            measured_raw
            if isinstance(measured_raw, datetime)
            else (batch.normalized_at_utc if batch is not None else None)
        )
        obis = str(matched_row.get("obis_code") or "") if matched_row else ""
        value_str = (
            str(matched_row.get("value"))
            if matched_row is not None and matched_row.get("value") is not None
            else None
        )
        raw_val_str = (
            str(matched_row.get("raw_value"))
            if matched_row is not None and matched_row.get("raw_value") is not None
            else None
        )
        unit_str = str(matched_row.get("unit") or "") if matched_row else ""
        quality = (
            str(matched_row.get("quality_flag") or "VALIDATED") if matched_row else "VALIDATED"
        )
        source_hes = (
            str(matched_row.get("source_hes") or "")
            if matched_row
            else (batch.hes_vendor if batch is not None else "ami")
        )
        normalized_fields: JsonDict = {
            "meter_serial": meter_serial
            or (str(matched_row.get("meter_serial")) if matched_row else ""),
            "source_batch_id": batch.id if batch is not None else batch_id,
            "source_hes": source_hes,
            "obis_code": obis,
            "value": value_str,
            "raw_value": raw_val_str,
            "unit": unit_str,
            "quality_flag": quality,
            "measured_at_utc": measured_dt.isoformat() if measured_dt is not None else None,
        }
        deliveries = meter_snapshot.deliveries if meter_snapshot is not None else ()
        gem_entries = meter_snapshot.gem_entries if meter_snapshot is not None else ()
        traces = meter_snapshot.traces if meter_snapshot is not None else ()
        batches_tuple = (batch,) if batch is not None else ()

        stage0 = RecordStageCardDto(
            stage_id="stage_0_source",
            stage_number=0,
            label="Source / HES Drop",
            status=PipelineStageStatus.SUCCEEDED,
            summary=f"Extracted from {source_hes} into batch {batch.id if batch else batch_id}.",
            timestamp_utc=batch.received_at_utc if batch is not None else measured_dt,
            replay_stage=ReplayStage.STAGE_0_SOURCE_REFETCH,
            replay_target_type=ReplayTargetType.BATCH,
            replay_target_id=batch.id if batch is not None else None,
            replayable=batch is not None,
            detail={"hes_vendor": source_hes},
        )
        stage1 = RecordStageCardDto(
            stage_id="stage_1_bronze",
            stage_number=1,
            label="Bronze Raw & Parse",
            status=PipelineStageStatus.SUCCEEDED,
            summary=(
                f"Parsed from WORM Bronze {batch.bronze_uri}."
                if batch is not None
                else "Parsed from immutable Bronze payload."
            ),
            timestamp_utc=batch.received_at_utc if batch is not None else measured_dt,
            replay_stage=ReplayStage.STAGE_1_BRONZE_RAW,
            replay_target_type=ReplayTargetType.BATCH,
            replay_target_id=batch.id if batch is not None else None,
            replayable=batch is not None,
            detail={"bronze_uri": batch.bronze_uri} if batch is not None else {},
        )
        stage2 = RecordStageCardDto(
            stage_id="stage_2_validation",
            stage_number=2,
            label="Pre-VEE & Silver",
            status=PipelineStageStatus.SUCCEEDED,
            summary=f"Validated {value_str or 'N/A'} {unit_str} ({obis or 'OBIS'}) · {quality}.",
            timestamp_utc=batch.normalized_at_utc if batch is not None else measured_dt,
            replayable=False,
            detail={"silver_uri": batch.silver_uri} if batch is not None else {},
        )
        stage3 = _delivery_stage_card(deliveries, fallback_batch=batch)
        return Result.ok(
            RecordDetailDto(
                entity_type=ExplorerEntityType.SILVER_INTERVAL,
                record_id=record_id,
                display_title=f"Interval {meter_serial} ({obis or 'OBIS'})",
                status=quality,
                correlation_id=batch.correlation_id if batch is not None else batch_id or None,
                updated_at_utc=measured_dt,
                normalized_fields=normalized_fields,
                raw_payload=raw_snippet_payload,
                stages=(stage0, stage1, stage2, stage3),
                gem_crosswalk=gem_entries,
                deliveries=deliveries,
                batches=batches_tuple,
                traces=traces,
            )
        )

    async def execute(self, query: GetRecordDetailQuery) -> Result[RecordDetailDto, DomainError]:
        if query.entity_type is ExplorerEntityType.SILVER_INTERVAL:
            return await self._get_silver_interval_detail(query.record_id)
        snapshot = await self._ops_store.get_record_detail_snapshot(
            entity_type=query.entity_type.value,
            record_id=query.record_id,
        )
        if snapshot is None:
            return Result.fail(
                DomainError(
                    code="RECORD_NOT_FOUND",
                    message=(
                        f"Record '{query.record_id}' of type '{query.entity_type.value}' "
                        "was not found."
                    ),
                    remediation_hint="Verify the record ID or search via Global Lineage Search.",
                    retryable=False,
                )
            )
        detail = _build_record_detail(snapshot)
        if detail is None:
            return Result.fail(
                DomainError(
                    code="RECORD_NOT_FOUND",
                    message=(
                        f"Record '{query.record_id}' of type '{query.entity_type.value}' "
                        "was not found."
                    ),
                    remediation_hint="Verify the record ID or search via Global Lineage Search.",
                    retryable=False,
                )
            )
        return Result.ok(detail)
