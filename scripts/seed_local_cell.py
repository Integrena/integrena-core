"""Idempotent local Utility Cell seeder for Postgres, RustFS Bronze/Quarantine/Silver, and dev mTLS certs."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import io
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ami import CompressionCodec
from ami.codecs import StorageCodec
from canonical import (
    BatchStatus,
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionProtocol,
    ConnectionStatus,
    ConnectionTestStatus,
    DeliveryMode,
    DeliverySourceRefType,
    DeliveryStatus,
    DeliveryTransport,
    ExtractionJobStatus,
    ExtractionSliceStatus,
    HesVendor,
    MeterStatus,
    OperatorAuditAction,
    OutageSeverity,
    OutageStatus,
    QuarantineReasonCode,
    SyncMode,
    SyncRunStatus,
    SyncTriggerType,
)
from config import CellSettings
from connectors.storage import ObstoreObjectStorage
from database import DatabaseProvider
from energy_store.models import (
    AuditLogRecord,
    BatchManifestRecord,
    ConnectionEntityRecord,
    ConnectionRecord,
    DeliveryLedgerRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
    MeterAssetRecord,
    OutageRecordOrm,
    SyncRunRecord,
)
from notification.domain import AlertCategory, NotificationChannel, NotificationSeverity
from notification.domain import DeliveryStatus as NotificationDeliveryStatus
from notification.models import (
    NotificationDeliveryRecord,
    NotificationRecordOrm,
    NotificationRouteRecord,
)
from strace.models import TraceEventRecord

logger = structlog.get_logger(__name__)

_BRONZE_LANDIS_XML = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n'
    b"<MeterReadingDocument>\n"
    b'  <Header correlationId="corr-mdm-local-001" hesVendor="landis_gyr"/>\n'
    b'  <MeterReading meterSerial="MTR-LG-10001" obis="1-0:1.8.0" ts="2026-12-09T00:00:00Z" value="142.85"/>\n'
    b'  <MeterReading meterSerial="MTR-UNKNOWN-999" obis="1-0:1.8.0" ts="2026-12-09T00:15:00Z" value="19.40"/>\n'
    b'  <MeterReading meterSerial="MTR-DST-404" obis="1-0:1.8.0" ts="2026-11-01T01:30:00" value="8.25"/>\n'
    b'  <MeterReading meterSerial="MTR-LG-10002" obis="1-0:1.8.0" ts="2026-12-09T00:30:00Z" value="-4.10"/>\n'
    b"</MeterReadingDocument>\n"
)

_BRONZE_ITRON_XML = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n'
    b"<ItronOpenWayReadings>\n"
    b'  <Reading meterSerial="MTR-IT-20001" obis="1-0:1.8.0" ts="2026-12-09T01:00:00Z" value="310.12"/>\n'
    b"</ItronOpenWayReadings>\n"
)


def build_dev_mtls_bundle(mtls_dir: Path, *, utility_id: str, days_valid: int = 365) -> Path:
    """Create a local self-signed development X.509 cert/key/CA bundle if absent."""
    mtls_dir.mkdir(parents=True, exist_ok=True)
    cert_path = mtls_dir / "client.crt"
    key_path = mtls_dir / "client.key"
    ca_path = mtls_dir / "ca.crt"
    if cert_path.is_file() and key_path.is_file() and ca_path.is_file():
        return cert_path

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, f"{utility_id}.integrena.local")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=7))
        .not_valid_after(now + timedelta(days=days_valid))
        .sign(private_key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    key_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    cert_path.write_bytes(cert_pem)
    key_path.write_bytes(key_pem)
    ca_path.write_bytes(cert_pem)
    return cert_path


def _find_xml_span(raw_xml: bytes, needle: bytes) -> tuple[int, int]:
    idx = raw_xml.find(needle)
    if idx < 0:
        return (0, min(64, len(raw_xml)))
    line_start = raw_xml.rfind(b"\n", 0, idx)
    start = 0 if line_start < 0 else line_start + 1
    line_end = raw_xml.find(b"\n", idx)
    end = len(raw_xml) if line_end < 0 else line_end
    return (start, max(1, end - start))


def build_sample_quarantine_parquet_bytes(raw_bronze_xml: bytes = _BRONZE_LANDIS_XML) -> bytes:
    """Build valid Pre-VEE Quarantine Parquet aligned with ParquetQuarantineQueryAdapter."""
    span_unknown = _find_xml_span(raw_bronze_xml, b"MTR-UNKNOWN-999")
    span_dst = _find_xml_span(raw_bronze_xml, b"MTR-DST-404")
    span_neg = _find_xml_span(raw_bronze_xml, b"MTR-LG-10002")

    table = pa.table(
        {
            "meter_serial": ["MTR-UNKNOWN-999", "MTR-DST-404", "MTR-LG-10002"],
            "reason_code": [
                QuarantineReasonCode.UNKNOWN_METER_ASSET.value,
                QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value,
                QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.value,
            ],
            "reason_detail": [
                "Meter serial 'MTR-UNKNOWN-999' absent from SCD-2 MeterAsset directory.",
                "Local timestamp '2026-11-01T01:30:00' lacks UTC fold offset during DST fall-back.",
                "Negative active energy import (-4.10 kWh) on unidirectional residential meter.",
            ],
            "remediation_hint": [
                QuarantineReasonCode.UNKNOWN_METER_ASSET.remediation_hint,
                QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.remediation_hint,
                QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.remediation_hint,
            ],
            "raw_measured_at": [
                "2026-12-09T00:15:00Z",
                "2026-11-01T01:30:00",
                "2026-12-09T00:30:00Z",
            ],
            "raw_captured_at": [
                "2026-12-09T00:16:00Z",
                "2026-12-09T00:16:05Z",
                "2026-12-09T00:31:00Z",
            ],
            "obis_code": ["1-0:1.8.0", "1-0:1.8.0", "1-0:1.8.0"],
            "raw_value": ["19.40", "8.25", "-4.10"],
            "raw_byte_offset": [span_unknown[0], span_dst[0], span_neg[0]],
            "raw_byte_length": [span_unknown[1], span_dst[1], span_neg[1]],
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def build_sample_silver_parquet_bytes() -> bytes:
    """Build valid Silver Parquet sample matching seed batch manifests."""
    table = pa.table(
        {
            "meter_serial": ["MTR-LG-10001", "MTR-IT-20001"],
            "obis_code": ["1-0:1.8.0", "1-0:1.8.0"],
            "interval_start_utc": ["2026-12-09T00:00:00Z", "2026-12-09T01:00:00Z"],
            "value_kwh": [142.85, 310.12],
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


async def _ensure_s3_bucket_exists(settings: CellSettings) -> None:
    """Create the configured S3 bucket via signed HTTP PUT if absent (idempotent)."""
    endpoint = settings.object_store_endpoint.rstrip("/")
    bucket = settings.object_store_bucket.strip()
    region = settings.object_store_region or "us-east-1"
    parsed = urlparse(endpoint)
    host_header = parsed.netloc
    now = datetime.now(UTC)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    empty_sha256 = hashlib.sha256(b"").hexdigest()

    canonical_uri = f"/{bucket}"
    canonical_headers = (
        f"host:{host_header}\nx-amz-content-sha256:{empty_sha256}\nx-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = (
        f"PUT\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{empty_sha256}"
    )
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
        f"{hashlib.sha256(canonical_request.encode('utf-8')).hexdigest()}"
    )

    def _hmac(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

    signing_key = _hmac(
        _hmac(
            _hmac(
                _hmac(("AWS4" + settings.object_store_secret_key).encode("utf-8"), date_stamp),
                region,
            ),
            "s3",
        ),
        "aws4_request",
    )
    signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={settings.object_store_access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.put(
            f"{endpoint}/{bucket}",
            headers={
                "x-amz-date": amz_date,
                "x-amz-content-sha256": empty_sha256,
                "Authorization": auth_header,
            },
        )
    if resp.status_code not in (200, 204, 409):
        raise RuntimeError(
            f"Unable to ensure S3 bucket '{bucket}' exists (HTTP {resp.status_code}): {resp.text}"
        )


async def _seed_object_storage(settings: CellSettings) -> dict[str, tuple[str, int]]:
    await _ensure_s3_bucket_exists(settings)
    storage = ObstoreObjectStorage.from_cell_config(
        scheme=settings.object_store_scheme.value,
        endpoint=settings.object_store_endpoint,
        bucket=settings.object_store_bucket,
        access_key=settings.object_store_access_key,
        secret_key=settings.object_store_secret_key,
        allow_http=settings.object_store_allow_http,
        region=settings.object_store_region,
    )
    gz_itron = StorageCodec.compress(_BRONZE_ITRON_XML, CompressionCodec.GZIP).unwrap()
    quarantine_parquet = build_sample_quarantine_parquet_bytes(_BRONZE_LANDIS_XML)
    silver_parquet = build_sample_silver_parquet_bytes()

    artifacts: tuple[tuple[str, bytes, str], ...] = (
        (
            "bronze/landis_gyr/2026/12/09/ig_bat_local_001.xml",
            _BRONZE_LANDIS_XML,
            "application/xml",
        ),
        ("bronze/itron/2026/12/09/ig_bat_local_002.xml.gz", gz_itron, "application/gzip"),
        (
            "quarantine/landis_gyr/2026/12/09/ig_bat_local_001.parquet",
            quarantine_parquet,
            "application/vnd.apache.parquet",
        ),
        (
            "silver/landis_gyr/2026/12/09/ig_bat_local_001.parquet",
            silver_parquet,
            "application/vnd.apache.parquet",
        ),
        (
            "silver/itron/2026/12/09/ig_bat_local_002.parquet",
            silver_parquet,
            "application/vnd.apache.parquet",
        ),
    )

    digests: dict[str, tuple[str, int]] = {}
    for uri, data, content_type in artifacts:
        put_res = await storage.put_bytes(uri, data, content_type=content_type)
        if put_res.is_err:
            err = put_res.unwrap_err()
            raise RuntimeError(f"Failed uploading sample object '{uri}': {err.code} {err.message}")
        digests[uri] = (hashlib.sha256(data).hexdigest(), len(data))
    return digests


async def _seed_postgres(session: AsyncSession, digests: dict[str, tuple[str, int]]) -> None:
    now = datetime.now(UTC)
    b1_uri = "bronze/landis_gyr/2026/12/09/ig_bat_local_001.xml"
    b2_uri = "bronze/itron/2026/12/09/ig_bat_local_002.xml.gz"
    b1_sha, b1_bytes = digests[b1_uri]
    b2_sha, b2_bytes = digests[b2_uri]

    meter_rows = [
        {
            "id": "ig_mtr_local_001",
            "meter_serial": "MTR-LG-10001",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "hes_endpoint_key": "lg-north-hes",
            "hes_device_id": "DEV-LG-10001",
            "service_point_id": "SP-NORTH-1001",
            "premise_id": "PRM-NORTH-1001",
            "sap_equipment_id": "SAP-EQ-10001",
            "transformer_id": "TX-401",
            "feeder_id": "FDR-NORTH-12",
            "iana_timezone": "America/New_York",
            "multiplier": Decimal("1.000000"),
            "register_digits": 6,
            "is_solar_bidirectional": False,
            "status": MeterStatus.ACTIVE.value,
            "effective_from_utc": now - timedelta(days=90),
            "is_current": True,
            "external_ids": {"oracle_mdm": "MDM-SP-1001", "sap_isu": "SAP-EQ-10001"},
        },
        {
            "id": "ig_mtr_local_002",
            "meter_serial": "MTR-LG-10002",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "hes_endpoint_key": "lg-south-hes",
            "hes_device_id": "DEV-LG-10002",
            "service_point_id": "SP-SOUTH-2001",
            "premise_id": "PRM-SOUTH-2001",
            "sap_equipment_id": "SAP-EQ-10002",
            "transformer_id": "TX-402",
            "feeder_id": "FDR-SOUTH-04",
            "iana_timezone": "America/New_York",
            "multiplier": Decimal("1.000000"),
            "register_digits": 6,
            "is_solar_bidirectional": False,
            "status": MeterStatus.ACTIVE.value,
            "effective_from_utc": now - timedelta(days=90),
            "is_current": True,
            "external_ids": {"oracle_mdm": "MDM-SP-2001"},
        },
        {
            "id": "ig_mtr_local_003",
            "meter_serial": "MTR-IT-20001",
            "hes_vendor": HesVendor.ITRON.value,
            "hes_endpoint_key": "itron-west-hes",
            "hes_device_id": "DEV-IT-20001",
            "service_point_id": "SP-NORTH-3001",
            "premise_id": "PRM-NORTH-3001",
            "sap_equipment_id": "SAP-EQ-20001",
            "transformer_id": "TX-401",
            "feeder_id": "FDR-NORTH-12",
            "iana_timezone": "America/Chicago",
            "multiplier": Decimal("1.000000"),
            "register_digits": 5,
            "is_solar_bidirectional": True,
            "status": MeterStatus.ACTIVE.value,
            "effective_from_utc": now - timedelta(days=60),
            "is_current": True,
            "external_ids": {"oracle_mdm": "MDM-SP-3001"},
        },
    ]
    await session.execute(pg_insert(MeterAssetRecord).values(meter_rows).on_conflict_do_nothing())

    batch_rows = [
        {
            "id": "ig_bat_local_001",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "hes_endpoint_key": "lg-north-hes",
            "correlation_id": "corr-mdm-local-001",
            "bronze_uri": b1_uri,
            "bronze_sha256": b1_sha,
            "bronze_bytes": b1_bytes,
            "silver_uri": "silver/landis_gyr/2026/12/09/ig_bat_local_001.parquet",
            "quarantine_uri": "quarantine/landis_gyr/2026/12/09/ig_bat_local_001.parquet",
            "raw_row_count": 120,
            "valid_row_count": 115,
            "quarantined_row_count": 3,
            "duplicate_row_count": 2,
            "status": BatchStatus.NORMALIZED.value,
            "received_at_utc": now - timedelta(hours=1),
            "normalized_at_utc": now - timedelta(minutes=55),
        },
        {
            "id": "ig_bat_local_002",
            "hes_vendor": HesVendor.ITRON.value,
            "hes_endpoint_key": "itron-west-hes",
            "correlation_id": "corr-mdm-local-002",
            "bronze_uri": b2_uri,
            "bronze_sha256": b2_sha,
            "bronze_bytes": b2_bytes,
            "silver_uri": "silver/itron/2026/12/09/ig_bat_local_002.parquet",
            "quarantine_uri": None,
            "raw_row_count": 80,
            "valid_row_count": 80,
            "quarantined_row_count": 0,
            "duplicate_row_count": 0,
            "status": BatchStatus.DELIVERED.value,
            "received_at_utc": now - timedelta(hours=3),
            "normalized_at_utc": now - timedelta(hours=2, minutes=50),
        },
    ]
    await session.execute(
        pg_insert(BatchManifestRecord).values(batch_rows).on_conflict_do_nothing()
    )

    job_rows = [
        {
            "id": "ig_job_local_001",
            "correlation_id": "corr-mdm-local-001",
            "temporal_workflow_id": "mdm-extract:corr-mdm-local-001",
            "requested_by_system": "oracle_mdm",
            "range_start_utc": now - timedelta(hours=24),
            "range_end_utc": now - timedelta(hours=1),
            "delivery_mode": DeliveryMode.STREAMING.value,
            "total_slices": 3,
            "completed_slices": 2,
            "failed_slices": 1,
            "status": ExtractionJobStatus.PARTIAL_SLA.value,
            "created_at_utc": now - timedelta(hours=1),
            "completed_at_utc": now - timedelta(minutes=45),
        },
        {
            "id": "ig_job_local_002",
            "correlation_id": "corr-mdm-local-002",
            "temporal_workflow_id": "mdm-extract:corr-mdm-local-002",
            "requested_by_system": "itron_ee",
            "range_start_utc": now - timedelta(hours=48),
            "range_end_utc": now - timedelta(hours=24),
            "delivery_mode": DeliveryMode.CONSOLIDATED.value,
            "total_slices": 1,
            "completed_slices": 1,
            "failed_slices": 0,
            "status": ExtractionJobStatus.COMPLETED.value,
            "created_at_utc": now - timedelta(hours=3),
            "completed_at_utc": now - timedelta(hours=2, minutes=40),
        },
    ]
    await session.execute(pg_insert(ExtractionJobRecord).values(job_rows).on_conflict_do_nothing())

    slice_rows = [
        {
            "id": "ig_slc_local_001",
            "job_id": "ig_job_local_001",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "hes_endpoint_key": "lg-north-hes",
            "slice_start_utc": now - timedelta(hours=24),
            "slice_end_utc": now - timedelta(hours=12),
            "meter_count": 1500,
            "status": ExtractionSliceStatus.DELIVERED.value,
            "batch_manifest_id": "ig_bat_local_001",
            "last_error_code": None,
            "last_error_detail": None,
            "dispatched_at_utc": now - timedelta(minutes=59),
            "completed_at_utc": now - timedelta(minutes=52),
        },
        {
            "id": "ig_slc_local_002",
            "job_id": "ig_job_local_001",
            "hes_vendor": HesVendor.ITRON.value,
            "hes_endpoint_key": "itron-west-hes",
            "slice_start_utc": now - timedelta(hours=12),
            "slice_end_utc": now - timedelta(hours=1),
            "meter_count": 950,
            "status": ExtractionSliceStatus.DELIVERED.value,
            "batch_manifest_id": None,
            "last_error_code": None,
            "last_error_detail": None,
            "dispatched_at_utc": now - timedelta(minutes=58),
            "completed_at_utc": now - timedelta(minutes=50),
        },
        {
            "id": "ig_slc_local_003",
            "job_id": "ig_job_local_001",
            "hes_vendor": HesVendor.ZONOS.value,
            "hes_endpoint_key": "zonos-central-hes",
            "slice_start_utc": now - timedelta(hours=12),
            "slice_end_utc": now - timedelta(hours=1),
            "meter_count": 420,
            "status": ExtractionSliceStatus.FAILED.value,
            "batch_manifest_id": None,
            "last_error_code": "HES_MTLS_TIMEOUT",
            "last_error_detail": "Timeout waiting for async Zonos HES file drop inside SLA window.",
            "dispatched_at_utc": now - timedelta(minutes=58),
            "completed_at_utc": now - timedelta(minutes=45),
        },
        {
            "id": "ig_slc_local_004",
            "job_id": "ig_job_local_002",
            "hes_vendor": HesVendor.ITRON.value,
            "hes_endpoint_key": "itron-west-hes",
            "slice_start_utc": now - timedelta(hours=48),
            "slice_end_utc": now - timedelta(hours=24),
            "meter_count": 800,
            "status": ExtractionSliceStatus.DELIVERED.value,
            "batch_manifest_id": "ig_bat_local_002",
            "last_error_code": None,
            "last_error_detail": None,
            "dispatched_at_utc": now - timedelta(hours=3),
            "completed_at_utc": now - timedelta(hours=2, minutes=45),
        },
    ]
    await session.execute(
        pg_insert(ExtractionSliceRecord).values(slice_rows).on_conflict_do_nothing()
    )

    delivery_rows = [
        {
            "id": "ig_dlv_local_001",
            "idempotency_key": "mdm:extract:oracle_mdm:corr-mdm-local-001:ig_slc_local_001:ig_bat_local_001",
            "target_system": "oracle_mdm",
            "transport": DeliveryTransport.OBJECT_CLAIM_CHECK.value,
            "source_ref_type": DeliverySourceRefType.BATCH.value,
            "source_ref_id": "ig_bat_local_001",
            "correlation_id": "corr-mdm-local-001",
            "status": DeliveryStatus.FAILED.value,
            "attempt_count": 3,
            "http_status_code": 503,
            "external_ack_id": None,
            "payload_sha256": b1_sha,
            "outbound_payload_uri": "silver/landis_gyr/2026/12/09/ig_bat_local_001.parquet",
            "error_code": "MDM_HTTP_503",
            "error_detail": "Oracle Utilities MDM returned HTTP 503 Service Unavailable during maintenance.",
            "record_count": 115,
            "created_at_utc": now - timedelta(minutes=40),
            "updated_at_utc": now - timedelta(minutes=35),
            "delivered_at_utc": None,
        },
        {
            "id": "ig_dlv_local_002",
            "idempotency_key": "mdm:extract:itron_ee:corr-mdm-local-002:ig_slc_local_004:ig_bat_local_002",
            "target_system": "itron_ee",
            "transport": DeliveryTransport.OBJECT_CLAIM_CHECK.value,
            "source_ref_type": DeliverySourceRefType.BATCH.value,
            "source_ref_id": "ig_bat_local_002",
            "correlation_id": "corr-mdm-local-002",
            "status": DeliveryStatus.DELIVERED.value,
            "attempt_count": 1,
            "http_status_code": 200,
            "external_ack_id": "ITRON-EE-ACK-4821",
            "payload_sha256": b2_sha,
            "outbound_payload_uri": "silver/itron/2026/12/09/ig_bat_local_002.parquet",
            "error_code": None,
            "error_detail": None,
            "record_count": 80,
            "created_at_utc": now - timedelta(hours=2, minutes=42),
            "updated_at_utc": now - timedelta(hours=2, minutes=41),
            "delivered_at_utc": now - timedelta(hours=2, minutes=41),
        },
    ]
    await session.execute(
        pg_insert(DeliveryLedgerRecord).values(delivery_rows).on_conflict_do_nothing()
    )

    outage_rows = [
        {
            "id": "ig_out_local_001",
            "external_outage_id": "ext-outage-feeder-north-12",
            "meter_serial": "MTR-LG-10001",
            "service_point_id": "SP-NORTH-1001",
            "transformer_id": "TX-401",
            "feeder_id": "FDR-NORTH-12",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "severity": OutageSeverity.FEEDER.value,
            "status": OutageStatus.ESCALATED.value,
            "escalation_group_workflow_id": "storm-esc:FDR-NORTH-12",
            "detected_at_utc": now - timedelta(minutes=30),
            "escalated_at_utc": now - timedelta(minutes=24),
        },
        {
            "id": "ig_out_local_002",
            "external_outage_id": "ext-outage-meter-south-10002",
            "meter_serial": "MTR-LG-10002",
            "service_point_id": "SP-SOUTH-2001",
            "transformer_id": "TX-402",
            "feeder_id": "FDR-SOUTH-04",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "severity": OutageSeverity.SINGLE_METER.value,
            "status": OutageStatus.OPEN.value,
            "escalation_group_workflow_id": None,
            "detected_at_utc": now - timedelta(minutes=8),
            "escalated_at_utc": None,
        },
    ]
    await session.execute(pg_insert(OutageRecordOrm).values(outage_rows).on_conflict_do_nothing())

    trace_rows = [
        {
            "id": "ig_trc_local_001",
            "trace_id": "trc_corr_local_001",
            "parent_trace_id": None,
            "original_trace_id": None,
            "correlation_id": "corr-mdm-local-001",
            "event_type": "BRONZE_LANDED",
            "actor": "SYSTEM",
            "metadata_json": {
                "batch_id": "ig_bat_local_001",
                "hes_vendor": "landis_gyr",
                "bronze_uri": b1_uri,
            },
            "created_at_utc": now - timedelta(minutes=56),
        },
        {
            "id": "ig_trc_local_002",
            "trace_id": "trc_corr_local_001_prevee",
            "parent_trace_id": "trc_corr_local_001",
            "original_trace_id": "trc_corr_local_001",
            "correlation_id": "corr-mdm-local-001",
            "event_type": "PREVEE_COMPLETED",
            "actor": "SYSTEM",
            "metadata_json": {
                "batch_id": "ig_bat_local_001",
                "valid_rows": 115,
                "quarantined_rows": 3,
            },
            "created_at_utc": now - timedelta(minutes=54),
        },
        {
            "id": "ig_trc_local_003",
            "trace_id": "trc_corr_local_002",
            "parent_trace_id": None,
            "original_trace_id": None,
            "correlation_id": "corr-mdm-local-002",
            "event_type": "DELIVERY_CONFIRMED",
            "actor": "SYSTEM",
            "metadata_json": {
                "batch_id": "ig_bat_local_002",
                "external_ack_id": "ITRON-EE-ACK-4821",
            },
            "created_at_utc": now - timedelta(hours=2, minutes=41),
        },
    ]
    await session.execute(pg_insert(TraceEventRecord).values(trace_rows).on_conflict_do_nothing())

    audit_rows = [
        {
            "id": "ig_aud_local_001",
            "actor_subject": "11111111-1111-4111-8111-111111111111",
            "action": OperatorAuditAction.QUARANTINE_REPROCESS.value,
            "resource_type": "batch_manifest",
            "resource_id": "ig_bat_local_001",
            "reason": "Baseline local Utility Cell dataset seeded for manual cockpit testing.",
            "metadata_json": {"utility_id": "reference-sandbox", "env": "local"},
            "created_at_utc": now - timedelta(minutes=30),
        }
    ]
    await session.execute(pg_insert(AuditLogRecord).values(audit_rows).on_conflict_do_nothing())

    connection_rows = [
        {
            "id": "ig_con_local_sap_isu",
            "slug": "sap-isu-local",
            "name": "SAP IS-U Local Simulator",
            "category": ConnectionCategory.ERP.value,
            "vendor": "sap_isu",
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/enterprise",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local"},
            "last_tested_at_utc": now - timedelta(minutes=15),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=15),
        },
        {
            "id": "ig_con_local_oracle_mdm",
            "slug": "oracle-mdm-local",
            "name": "Oracle Utilities MDM Local",
            "category": ConnectionCategory.MDM.value,
            "vendor": "oracle_mdm",
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/enterprise",
            "auth_type": ConnectionAuthType.MTLS.value,
            "secret_ref": None,
            "mtls_cert_path": "client.crt",
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local"},
            "last_tested_at_utc": now - timedelta(minutes=20),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=20),
        },
    ]
    await session.execute(
        pg_insert(ConnectionRecord).values(connection_rows).on_conflict_do_nothing()
    )

    entity_rows = [
        {
            "id": "ig_ent_local_meter_assets",
            "connection_id": "ig_con_local_sap_isu",
            "source_entity_name": "MeterAssets",
            "canonical_entity_type": CanonicalSyncEntityType.METER_ASSET.value,
            "is_enabled": True,
            "sync_mode": SyncMode.MANUAL.value,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "webhook_secret_ref": None,
            "schema_json": {"primary_key": "meter_serial"},
            "checkpoint_cursor": (now - timedelta(hours=1)).isoformat(),
            "total_records_synced": 3,
            "last_synced_at_utc": now - timedelta(hours=1),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_ent_local_service_orders",
            "connection_id": "ig_con_local_sap_isu",
            "source_entity_name": "ServiceOrders",
            "canonical_entity_type": CanonicalSyncEntityType.SERVICE_ORDER.value,
            "is_enabled": True,
            "sync_mode": SyncMode.WEBHOOK.value,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "webhook_secret_ref": "sap_isu_webhook_hmac",
            "schema_json": {"primary_key": "external_order_id"},
            "checkpoint_cursor": None,
            "total_records_synced": 2,
            "last_synced_at_utc": now - timedelta(hours=2),
            "updated_at_utc": now - timedelta(hours=2),
        },
    ]
    await session.execute(
        pg_insert(ConnectionEntityRecord).values(entity_rows).on_conflict_do_nothing()
    )

    sync_run_rows = [
        {
            "id": "ig_run_local_001",
            "connection_entity_id": "ig_ent_local_meter_assets",
            "trigger_type": SyncTriggerType.MANUAL.value,
            "status": SyncRunStatus.COMPLETED.value,
            "temporal_workflow_id": "sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed",
            "correlation_id": "sync:sap-isu-local:seed001",
            "records_fetched": 3,
            "records_synced": 3,
            "records_failed": 0,
            "error_detail": None,
            "started_at_utc": now - timedelta(hours=1, minutes=1),
            "completed_at_utc": now - timedelta(hours=1),
        }
    ]
    await session.execute(pg_insert(SyncRunRecord).values(sync_run_rows).on_conflict_do_nothing())

    notification_route_rows: list[dict[str, object]] = [
        {
            "id": "nrt_local_outage_inapp",
            "name": "Storm Outage Escalations (In-App)",
            "event_type": "energy.outage.escalated",
            "channel": NotificationChannel.IN_APP.value,
            "min_severity": NotificationSeverity.HIGH.value,
            "target_audiences": ["*"],
            "endpoint_url": None,
            "secret_ref": None,
            "channel_config_json": {},
            "cooldown_seconds": 300,
            "non_suppressible": True,
            "enabled": True,
            "created_at": now - timedelta(days=7),
            "updated_at": now - timedelta(days=7),
        },
        {
            "id": "nrt_local_outage_sink",
            "name": "Storm Outage Escalations (Local Dev Sink)",
            "event_type": "energy.outage.escalated",
            "channel": NotificationChannel.LOCAL_SINK.value,
            "min_severity": NotificationSeverity.CRITICAL.value,
            "target_audiences": ["*"],
            "endpoint_url": None,
            "secret_ref": None,
            "channel_config_json": {},
            "cooldown_seconds": 300,
            "non_suppressible": True,
            "enabled": True,
            "created_at": now - timedelta(days=7),
            "updated_at": now - timedelta(days=7),
        },
        {
            "id": "nrt_local_quarantine_inapp",
            "name": "Pre-VEE Quarantine Threshold Breach (In-App)",
            "event_type": "energy.quarantine.threshold_breached",
            "channel": NotificationChannel.IN_APP.value,
            "min_severity": NotificationSeverity.WARNING.value,
            "target_audiences": ["*"],
            "endpoint_url": None,
            "secret_ref": None,
            "channel_config_json": {},
            "cooldown_seconds": 900,
            "non_suppressible": False,
            "enabled": True,
            "created_at": now - timedelta(days=7),
            "updated_at": now - timedelta(days=7),
        },
        {
            "id": "nrt_local_sync_failed_inapp",
            "name": "Connection Sync Failures (In-App)",
            "event_type": "energy.sync.failed",
            "channel": NotificationChannel.IN_APP.value,
            "min_severity": NotificationSeverity.HIGH.value,
            "target_audiences": ["*"],
            "endpoint_url": None,
            "secret_ref": None,
            "channel_config_json": {},
            "cooldown_seconds": 600,
            "non_suppressible": False,
            "enabled": True,
            "created_at": now - timedelta(days=7),
            "updated_at": now - timedelta(days=7),
        },
        {
            "id": "nrt_local_replay_inapp",
            "name": "Replay Completions (In-App)",
            "event_type": "energy.replay.completed",
            "channel": NotificationChannel.IN_APP.value,
            "min_severity": NotificationSeverity.INFO.value,
            "target_audiences": ["*"],
            "endpoint_url": None,
            "secret_ref": None,
            "channel_config_json": {},
            "cooldown_seconds": 60,
            "non_suppressible": False,
            "enabled": True,
            "created_at": now - timedelta(days=7),
            "updated_at": now - timedelta(days=7),
        },
    ]
    await session.execute(
        pg_insert(NotificationRouteRecord).values(notification_route_rows).on_conflict_do_nothing()
    )

    notification_record_rows = [
        {
            "id": "ntf_local_storm_001",
            "event_type": "energy.outage.escalated",
            "category": AlertCategory.OUTAGE.value,
            "severity": NotificationSeverity.CRITICAL.value,
            "title": "[CRITICAL] Feeder FDR-NORTH-12 Outage Escalated to OMS",
            "body": "Transformer TX-401 / Feeder FDR-NORTH-12 exceeded storm outage threshold. Escalated via storm-esc:FDR-NORTH-12.",
            "dedup_key": "outage:FDR-NORTH-12",
            "idempotency_key": "seed-ntf-storm-001",
            "source_service": "energy.OutageEscalationSweepWorkflow",
            "correlation_id": "storm-esc:FDR-NORTH-12",
            "deep_link_path": "/outages?feederId=FDR-NORTH-12",
            "payload_json": {"feeder_id": "FDR-NORTH-12", "transformer_id": "TX-401"},
            "target_audiences": ["*"],
            "recipient_subject": None,
            "suppressed_count": 42,
            "non_suppressible": True,
            "created_at": now - timedelta(minutes=24),
        },
        {
            "id": "ntf_local_quar_001",
            "event_type": "energy.quarantine.threshold_breached",
            "category": AlertCategory.DATA_QUALITY.value,
            "severity": NotificationSeverity.HIGH.value,
            "title": "[HIGH] Batch ig_bat_local_001 Quarantined 3 Intervals",
            "body": "Landis+Gyr AMI batch ig_bat_local_001 flagged 3 intervals for negative consumption / clock drift during Pre-VEE validation.",
            "dedup_key": "quarantine:ig_bat_local_001",
            "idempotency_key": "seed-ntf-quar-001",
            "source_service": "energy.MdmHesExtractWorkflow",
            "correlation_id": "corr-mdm-local-001",
            "deep_link_path": "/quarantine?batchId=ig_bat_local_001",
            "payload_json": {"batch_id": "ig_bat_local_001", "quarantined_rows": 3},
            "target_audiences": ["*"],
            "recipient_subject": None,
            "suppressed_count": 0,
            "non_suppressible": False,
            "created_at": now - timedelta(minutes=53),
        },
        {
            "id": "ntf_local_replay_001",
            "event_type": "energy.replay.completed",
            "category": AlertCategory.REPLAY.value,
            "severity": NotificationSeverity.INFO.value,
            "title": "[INFO] Batch ig_bat_local_002 MDM Delivery Confirmed",
            "body": "Itron OpenWay batch ig_bat_local_002 (80 intervals) confirmed delivered to Itron EE (ITRON-EE-ACK-4821).",
            "dedup_key": "replay:ig_bat_local_002",
            "idempotency_key": "seed-ntf-replay-001",
            "source_service": "energy.ReplayWorkflow",
            "correlation_id": "corr-mdm-local-002",
            "deep_link_path": "/deliveries?correlationId=corr-mdm-local-002",
            "payload_json": {"batch_id": "ig_bat_local_002", "ack_id": "ITRON-EE-ACK-4821"},
            "target_audiences": ["*"],
            "recipient_subject": None,
            "suppressed_count": 0,
            "non_suppressible": False,
            "created_at": now - timedelta(hours=2, minutes=40),
        },
    ]
    await session.execute(
        pg_insert(NotificationRecordOrm).values(notification_record_rows).on_conflict_do_nothing()
    )

    notification_delivery_rows = [
        {
            "id": "ndl_local_storm_inapp",
            "notification_id": "ntf_local_storm_001",
            "route_id": "nrt_local_outage_inapp",
            "route_name": "Storm Outage Escalations (Cockpit Inbox)",
            "channel": NotificationChannel.IN_APP.value,
            "status": NotificationDeliveryStatus.DELIVERED.value,
            "attempt_count": 1,
            "http_status": None,
            "error_code": None,
            "error_message": None,
            "external_message_id": None,
            "last_attempt_at": now - timedelta(minutes=24),
            "delivered_at": now - timedelta(minutes=24),
            "created_at": now - timedelta(minutes=24),
        },
        {
            "id": "ndl_local_quar_inapp",
            "notification_id": "ntf_local_quar_001",
            "route_id": "nrt_local_quarantine_inapp",
            "route_name": "AMI Quarantine Threshold Breached (Cockpit Inbox)",
            "channel": NotificationChannel.IN_APP.value,
            "status": NotificationDeliveryStatus.DELIVERED.value,
            "attempt_count": 1,
            "http_status": None,
            "error_code": None,
            "error_message": None,
            "external_message_id": None,
            "last_attempt_at": now - timedelta(minutes=53),
            "delivered_at": now - timedelta(minutes=53),
            "created_at": now - timedelta(minutes=53),
        },
        {
            "id": "ndl_local_replay_inapp",
            "notification_id": "ntf_local_replay_001",
            "route_id": "nrt_local_replay_inapp",
            "route_name": "Pipeline Replay Completed (Cockpit Inbox)",
            "channel": NotificationChannel.IN_APP.value,
            "status": NotificationDeliveryStatus.DELIVERED.value,
            "attempt_count": 1,
            "http_status": None,
            "error_code": None,
            "error_message": None,
            "external_message_id": None,
            "last_attempt_at": now - timedelta(hours=2, minutes=40),
            "delivered_at": now - timedelta(hours=2, minutes=40),
            "created_at": now - timedelta(hours=2, minutes=40),
        },
        {
            "id": "ndl_local_storm_001",
            "notification_id": "ntf_local_storm_001",
            "route_id": "nrt_local_outage_sink",
            "route_name": "Storm Outage Escalations (Local Dev Sink)",
            "channel": NotificationChannel.LOCAL_SINK.value,
            "status": NotificationDeliveryStatus.DELIVERED.value,
            "attempt_count": 1,
            "http_status": 200,
            "error_code": None,
            "error_message": None,
            "external_message_id": "local-sink:ndl_local_storm_001",
            "last_attempt_at": now - timedelta(minutes=24),
            "delivered_at": now - timedelta(minutes=24),
            "created_at": now - timedelta(minutes=24),
        },
        {
            "id": "ndl_local_storm_wh_fail",
            "notification_id": "ntf_local_storm_001",
            "route_id": None,
            "route_name": "PagerDuty On-Call Dispatch",
            "channel": NotificationChannel.PAGERDUTY.value,
            "status": NotificationDeliveryStatus.FAILED.value,
            "attempt_count": 3,
            "http_status": 503,
            "error_code": "PAGERDUTY_HTTP_503",
            "error_message": "PagerDuty endpoint returned retryable HTTP 503 during peak storm window.",
            "external_message_id": None,
            "last_attempt_at": now - timedelta(minutes=22),
            "delivered_at": None,
            "created_at": now - timedelta(minutes=24),
        },
    ]
    await session.execute(
        pg_insert(NotificationDeliveryRecord)
        .values(notification_delivery_rows)
        .on_conflict_do_nothing()
    )


async def seed_local_cell(settings: CellSettings) -> Path:
    """Seed mTLS certs, RustFS Bronze/Quarantine/Silver objects, and PostgreSQL tables idempotently."""
    mtls_dir = settings.mtls_dir or (settings.secrets_dir / "mtls")
    cert_path = await asyncio.to_thread(
        build_dev_mtls_bundle, mtls_dir, utility_id=settings.utility_id
    )
    if settings.secrets_dir is not None:
        settings.secrets_dir.mkdir(parents=True, exist_ok=True)
        wh_secret_file = settings.secrets_dir / "sap_isu_webhook_hmac"
        if not wh_secret_file.is_file():
            wh_secret_file.write_text("local-dev-sap-webhook-hmac-secret", encoding="utf-8")
    digests = await _seed_object_storage(settings)

    db_provider = DatabaseProvider.from_url(settings.database_url)
    try:
        async with db_provider.session() as session:
            await _seed_postgres(session, digests)
            await session.commit()
    finally:
        await db_provider.close()

    logger.info(
        "local_cell_seeded",
        utility_id=settings.utility_id,
        mtls_cert_path=str(cert_path),
        artifact_count=len(digests),
    )
    return cert_path


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint seeding the local Integrena Utility Cell cleanly."""
    parser = argparse.ArgumentParser(description="Seed local Integrena Utility Cell sample data.")
    _ = parser.parse_args(argv)
    settings = CellSettings.from_env()
    cert_path = asyncio.run(seed_local_cell(settings))
    sys.stdout.write(
        "Local Utility Cell seeded cleanly.\n"
        f"- mTLS dev cert: {cert_path}\n"
        "- Batches: ig_bat_local_001 (NORMALIZED + 3 quarantine rows), ig_bat_local_002 (DELIVERED + gzip)\n"
        "- Extraction Jobs: ig_job_local_001 (PARTIAL_SLA, failed slice ig_slc_local_003), ig_job_local_002 (COMPLETED)\n"
        "- Deliveries: ig_dlv_local_001 (FAILED 503 - replayable), ig_dlv_local_002 (DELIVERED)\n"
        "- Outages: ig_out_local_001 (ESCALATED FDR-NORTH-12), ig_out_local_002 (OPEN SINGLE_METER)\n"
        "- Local Keycloak Logins (password: integrena123): admin@utility.local, operator@utility.local, viewer@utility.local\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
