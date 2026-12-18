"""Parquet quarantine and domain seed helpers for Energy Cockpit tests."""

from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    DeliverySourceRefType,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterLifecycleStatus,
    QuarantineReasonCode,
)
from energy.logic.vee.schemas.arrow_schemas import SILVER_READINGS_SCHEMA, table_to_parquet_bytes
from seedwork import generate_id
from storage import CompressionCodec
from storage.codecs import StorageCodec
from strace import TraceLineageItemDTO, TraceStatus


@dataclass(frozen=True)
class CockpitSampleData:
    """Seed dataset for Energy Operations Cockpit HTTP tests."""

    bronze_raw: bytes
    gz_raw: bytes
    batch: BatchManifest
    gz_batch: BatchManifest
    job: ExtractionJob
    slc: ExtractionSlice
    slc_delivered: ExtractionSlice
    delivery: DeliveryLedgerEntry
    delivered_entry: DeliveryLedgerEntry
    meter_event: MeterEvent
    meter: MeterAsset
    trace_item: TraceLineageItemDTO


def make_quarantine_parquet_bytes() -> bytes:
    """Build Parquet using exact QUARANTINE_READINGS_SCHEMA column names."""
    table = pa.table(
        {
            "meter_serial": ["M-Q-1", "M-Q-2"],
            "reason_code": [
                QuarantineReasonCode.UNKNOWN_METER_ASSET.value,
                QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value,
            ],
            "reason_detail": ["Meter not found", "Missing offset during fall-back"],
            "remediation_hint": ["", ""],
            "raw_measured_at": ["2026-06-01T00:00:00Z", "2026-06-01T00:15:00Z"],
            "obis_code": ["1-0:1.8.0", "1-0:1.8.0"],
            "raw_value": ["14.2", "15.1"],
            "raw_byte_offset": [128, 256],
            "raw_byte_length": [64, 72],
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def build_cockpit_sample_data(now: datetime) -> CockpitSampleData:
    """Create linked Energy batches, jobs, slices, deliveries, events, and traces."""
    bronze_raw = (
        b"<MeterReadingDocument><Meter>M-100</Meter><Value>42.5</Value></MeterReadingDocument>"
    )
    bronze_sha = hashlib.sha256(bronze_raw).hexdigest()
    gz_raw = StorageCodec.compress(bronze_raw, CompressionCodec.GZIP).unwrap()
    gz_sha = hashlib.sha256(gz_raw).hexdigest()
    batch = BatchManifest(
        id="ig_bat_001",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        correlation_id="corr-mdm-100",
        bronze_uri="bronze/landis/b1.xml",
        bronze_sha256=bronze_sha,
        bronze_bytes=len(bronze_raw),
        silver_uri="silver/landis/b1.parquet",
        quarantine_uri="quarantine/landis/b1.parquet",
        raw_row_count=100,
        valid_row_count=98,
        quarantined_row_count=2,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now - timedelta(hours=1),
        normalized_at_utc=now - timedelta(minutes=55),
    )
    gz_batch = BatchManifest(
        id="ig_bat_gz",
        hes_vendor="itron",
        hes_endpoint_key="itron-west",
        correlation_id="corr-gz-1",
        bronze_uri="bronze/itron/b2.xml.gz",
        bronze_sha256=gz_sha,
        bronze_bytes=len(gz_raw),
        raw_row_count=10,
        valid_row_count=10,
        quarantined_row_count=0,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now - timedelta(hours=2),
        normalized_at_utc=now - timedelta(hours=2),
    )
    job = ExtractionJob(
        id="ig_job_001",
        correlation_id="corr-mdm-100",
        temporal_workflow_id="mdm-extract:corr-mdm-100",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(days=1),
        range_end_utc=now,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=2,
        completed_slices=1,
        failed_slices=1,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=now - timedelta(hours=2),
    )
    slc = ExtractionSlice(
        id="ig_slc_001",
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=now - timedelta(days=1),
        slice_end_utc=now,
        meter_count=500,
        status=ExtractionSliceStatus.FAILED,
        last_error_code="HES_TIMEOUT",
    )
    slc_delivered = ExtractionSlice(
        id="ig_slc_done",
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=now - timedelta(days=1),
        slice_end_utc=now,
        meter_count=200,
        status=ExtractionSliceStatus.DELIVERED,
        completed_at_utc=now - timedelta(minutes=10),
    )
    delivery = DeliveryLedgerEntry(
        id="ig_dlv_001",
        idempotency_key="mdm:extract:oracle_mdm:corr-mdm-100:ig_slc_001:ig_bat_001",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        correlation_id="corr-mdm-100",
        status=DeliveryStatus.FAILED,
        attempt_count=3,
        http_status_code=503,
        external_ack_id="ORACLE-ACK-99",
        payload_sha256=bronze_sha,
        outbound_payload_uri="silver/landis/b1.parquet",
        error_code="MDM_HTTP_503",
        record_count=98,
        created_at_utc=now - timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=25),
    )
    delivered_entry = DeliveryLedgerEntry(
        id="ig_dlv_done",
        idempotency_key="mdm:extract:oracle_mdm:done",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        correlation_id="corr-done",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        http_status_code=200,
        payload_sha256=bronze_sha,
        outbound_payload_uri="silver/landis/b1.parquet",
        record_count=98,
        created_at_utc=now - timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=25),
        delivered_at_utc=now - timedelta(minutes=25),
    )
    meter_event = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-out-1",
            meter_serial="M-100",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=20),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-7",
            transformer_id="TX-70",
            details_json={"voltage_v": 0.0, "phases": ["A", "B"], "meta": {"code": "3.26.0.85"}},
        )
    ).unwrap()
    meter = MeterAsset(
        id=generate_id(EnergyIdPrefix.METER_ASSET),
        meter_serial="M-100",
        service_point_code="SP-100",
        manufacturer="Landis+Gyr",
        model_code="E650",
        iana_timezone="America/New_York",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        effective_from_utc=now - timedelta(days=100),
    )
    trace_item = TraceLineageItemDTO(
        trace_id="ig_trc_100",
        correlation_id="corr-mdm-100",
        status=TraceStatus.FAILED,
        primary_layer="DELIVERY",
        created_at=now - timedelta(minutes=25),
        replay_count=0,
    )
    return CockpitSampleData(
        bronze_raw=bronze_raw,
        gz_raw=gz_raw,
        batch=batch,
        gz_batch=gz_batch,
        job=job,
        slc=slc,
        slc_delivered=slc_delivered,
        delivery=delivery,
        delivered_entry=delivered_entry,
        meter_event=meter_event,
        meter=meter,
        trace_item=trace_item,
    )


def silver_parquet_bytes() -> bytes:
    """Build a minimal valid 1-row Silver interval readings Parquet payload."""
    now = datetime(2026, 6, 1, 0, 15, tzinfo=UTC)
    table = pa.Table.from_pydict(
        {
            "meter_serial": ["LG-100001"],
            "service_point_id": ["SP-100"],
            "premise_id": ["PREM-100"],
            "feeder_id": ["FDR-10"],
            "transformer_id": ["TX-10"],
            "profile_type": ["INTERVAL_LOAD"],
            "obis_code": ["1-0:1.8.0"],
            "reading_kind": ["ACTIVE_ENERGY_IMPORT"],
            "tariff_tier": [0],
            "captured_at_utc": [now],
            "measured_at_utc": [now],
            "interval_start_utc": [now],
            "local_timestamp": ["2026-06-01T00:15:00Z"],
            "is_dst_transition": [False],
            "value": [Decimal("12.500000")],
            "raw_value": [Decimal("12.500000")],
            "consumption_delta": [Decimal("12.500000")],
            "multiplier": [Decimal("1.000000")],
            "unit": ["kWh"],
            "revision": [1],
            "status_word": [0],
            "reading_reason": [1],
            "data_source": [1],
            "voltage_v": [240.0],
            "quality_flag": ["VALIDATED"],
            "source_hes": ["landis_gyr"],
            "source_batch_id": ["ig_bat_exp_1"],
            "original_batch_id": ["ig_bat_exp_1"],
            "raw_byte_offset": [0],
            "raw_byte_length": [40],
        },
        schema=SILVER_READINGS_SCHEMA,
    )
    return table_to_parquet_bytes(table)
