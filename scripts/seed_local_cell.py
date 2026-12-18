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
from enum import StrEnum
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

from audit.models import AuditLogRecord
from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionStatus,
    ConnectionTestStatus,
    SyncFromWindow,
    SyncMode,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
)
from connections.models import (
    ConnectionEntityRecord,
    ConnectionRecord,
    SyncRunRecord,
)
from database import DatabaseProvider
from delivery_ledger import (
    DeliveryStatus,
    DeliveryTransport,
)
from delivery_ledger.models import DeliveryLedgerRecord
from energy.entities.models import (
    BatchStatus,
    CanonicalSyncEntityType,
    CommodityType,
    ConnectionCategory,
    ConsumerLifecycleStatus,
    ConsumerType,
    DeliveryMode,
    DeliverySourceRefType,
    EnergyAuditAction,
    ExtractionJobStatus,
    ExtractionSliceStatus,
    HesVendor,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterLifecycleStatus,
    PhaseConfiguration,
    PremiseType,
    ProfileType,
    QualityFlag,
    QuarantineReasonCode,
    ReadingKind,
    ServiceOrderStatus,
    ServiceOrderType,
    ServicePointLifecycleStatus,
    WorkOrderPriority,
    WorkOrderStatus,
)
from energy.entities.policy_schemas import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
from energy.entities.tables import (
    BatchManifestRecord,
    ConsumerRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
    GridTopologyRecord,
    MeterAssetRecord,
    MeterEventRecord,
    MeterHesBindingRecord,
    PremiseRecord,
    ServiceOrderRecord,
    ServicePointRecord,
    WorkOrderRecord,
)
from energy.logic.vee.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    SILVER_READINGS_SCHEMA,
)
from notification.domain import AlertCategory, NotificationChannel, NotificationSeverity
from notification.domain import DeliveryStatus as NotificationDeliveryStatus
from notification.models import (
    NotificationDeliveryRecord,
    NotificationRecordOrm,
    NotificationRouteRecord,
)
from policies import PolicyRecord
from simulators.common.world import (
    DEFAULT_LOCAL_SIMULATOR_SCALE,
    DEFAULT_LOCAL_SIMULATOR_SEED,
    UtilityAssetRegistry,
)
from storage import CompressionCodec
from storage.adapters import ObstoreObjectStorage
from storage.codecs import StorageCodec
from strace.models import TraceEventRecord
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
)
from webhooks.models import (
    WebhookEndpointRecord,
    WebhookEventRouteRecord,
)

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
    """Build valid 27-column QUARANTINE_READINGS_SCHEMA Parquet for local Cockpit & Reprocess."""
    span_unknown = _find_xml_span(raw_bronze_xml, b"MTR-UNKNOWN-999")
    span_dst = _find_xml_span(raw_bronze_xml, b"MTR-DST-404")
    span_neg = _find_xml_span(raw_bronze_xml, b"MTR-LG-10002")
    quarantined_at = datetime(2026, 12, 9, 0, 35, tzinfo=UTC)
    bronze_uri = "bronze/landis_gyr/2026/12/09/ig_bat_local_001.xml"

    table = pa.Table.from_pydict(
        {
            "batch_id": ["ig_bat_local_001"] * 3,
            "original_batch_id": ["ig_bat_local_001"] * 3,
            "hes_vendor": [HesVendor.LANDIS_GYR.value] * 3,
            "hes_endpoint_key": ["lg-north-hes"] * 3,
            "bronze_uri": [bronze_uri] * 3,
            "row_index": [1, 2, 3],
            "meter_serial": ["MTR-UNKNOWN-999", "MTR-DST-404", "MTR-LG-10002"],
            "service_point_id": [None, None, "SP-SOUTH-2001"],
            "profile_type": [ProfileType.INTERVAL_LOAD.value] * 3,
            "obis_code": ["1-0:1.8.0"] * 3,
            "raw_captured_at": [
                "2026-12-09T00:16:00Z",
                "2026-12-09T00:16:05Z",
                "2026-12-09T00:31:00Z",
            ],
            "raw_measured_at": [
                "2026-12-09T00:15:00Z",
                "2026-11-01T01:30:00",
                "2026-12-09T00:30:00Z",
            ],
            "interval_minutes": [15, 15, 15],
            "raw_value": ["19.40", "8.25", "-4.10"],
            "unit": ["kWh", "kWh", "kWh"],
            "revision": [0, 0, 0],
            "status_word": [0, 0, 0],
            "reading_reason": [0, 0, 0],
            "data_source": [1, 1, 1],
            "voltage_v": [240.0, 240.0, 240.0],
            "vendor_quality_flag": ["VALID", "VALID", "VALID"],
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
            "quarantined_at_utc": [quarantined_at] * 3,
            "raw_byte_offset": [span_unknown[0], span_dst[0], span_neg[0]],
            "raw_byte_length": [span_unknown[1], span_dst[1], span_neg[1]],
        },
        schema=QUARANTINE_READINGS_SCHEMA,
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def build_sample_silver_parquet_bytes(
    *,
    batch_id: str,
    hes_vendor: str,
    rows: list[tuple[str, str, str, str, str, datetime, Decimal]],
) -> bytes:
    """Build valid 30-column SILVER_READINGS_SCHEMA Parquet sample matching seed batches."""
    records: list[dict[str, object]] = []
    for idx, (serial, sp_code, premise_code, feeder_id, transformer_id, ts_utc, val) in enumerate(
        rows
    ):
        captured = ts_utc + timedelta(minutes=1)
        records.append(
            {
                "meter_serial": serial,
                "service_point_id": sp_code,
                "premise_id": premise_code,
                "feeder_id": feeder_id,
                "transformer_id": transformer_id,
                "profile_type": ProfileType.INTERVAL_LOAD.value,
                "obis_code": "1-0:1.8.0",
                "reading_kind": ReadingKind.ACTIVE_ENERGY_IMPORT.value,
                "tariff_tier": 0,
                "captured_at_utc": captured,
                "measured_at_utc": ts_utc,
                "interval_start_utc": ts_utc - timedelta(minutes=15),
                "local_timestamp": ts_utc.isoformat(),
                "is_dst_transition": False,
                "value": val,
                "raw_value": val,
                "consumption_delta": val,
                "multiplier": Decimal("1.000000"),
                "unit": "kWh",
                "revision": 0,
                "status_word": 0,
                "reading_reason": 0,
                "data_source": 1,
                "voltage_v": 240.0,
                "quality_flag": QualityFlag.VALIDATED.value,
                "source_hes": hes_vendor,
                "source_batch_id": batch_id,
                "original_batch_id": None,
                "raw_byte_offset": idx * 96,
                "raw_byte_length": 92,
            }
        )
    table = pa.Table.from_pylist(records, schema=SILVER_READINGS_SCHEMA)
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


async def _ensure_s3_bucket_exists(settings: RuntimeSettings) -> None:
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


async def _seed_object_storage(settings: RuntimeSettings) -> dict[str, tuple[str, int]]:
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
    silver_landis_parquet = build_sample_silver_parquet_bytes(
        batch_id="ig_bat_local_001",
        hes_vendor=HesVendor.LANDIS_GYR.value,
        rows=[
            (
                "MTR-LG-10001",
                "SP-NORTH-1001",
                "PRM-NORTH-1001",
                "FDR-NORTH-12",
                "TX-401",
                datetime(2026, 12, 9, 0, 0, tzinfo=UTC),
                Decimal("142.850000"),
            ),
            (
                "MTR-LG-10002",
                "SP-SOUTH-2001",
                "PRM-SOUTH-2001",
                "FDR-SOUTH-04",
                "TX-402",
                datetime(2026, 12, 9, 0, 15, tzinfo=UTC),
                Decimal("18.420000"),
            ),
        ],
    )
    silver_itron_parquet = build_sample_silver_parquet_bytes(
        batch_id="ig_bat_local_002",
        hes_vendor=HesVendor.ITRON.value,
        rows=[
            (
                "MTR-IT-20001",
                "SP-NORTH-3001",
                "PRM-NORTH-3001",
                "FDR-NORTH-12",
                "TX-401",
                datetime(2026, 12, 9, 1, 0, tzinfo=UTC),
                Decimal("310.120000"),
            ),
        ],
    )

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
            silver_landis_parquet,
            "application/vnd.apache.parquet",
        ),
        (
            "silver/itron/2026/12/09/ig_bat_local_002.parquet",
            silver_itron_parquet,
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

    # Insert connections FIRST so nullable lineage FKs resolve cleanly.
    connection_rows = [
        {
            "id": "ig_con_local_sap_isu",
            "slug": "sap-isu-local",
            "name": "SAP IS-U CIS / ERP",
            "category": ConnectionCategory.ERP.value,
            "vendor": "sap_isu",
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/cis/sap-isu",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "role": "system_of_record"},
            "last_tested_at_utc": now - timedelta(minutes=15),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=15),
        },
        {
            "id": "ig_con_local_esri_gis",
            "slug": "esri-gis-local",
            "name": "Esri ArcGIS Utility Network",
            "category": ConnectionCategory.GIS.value,
            "vendor": "esri_gis",
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/gis/esri",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "role": "grid_topology"},
            "last_tested_at_utc": now - timedelta(minutes=18),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=18),
        },
        {
            "id": "ig_con_local_landis_gyr",
            "slug": "landis-gyr-hes-local",
            "name": "Landis+Gyr Gridstream HES",
            "category": ConnectionCategory.HES.value,
            "vendor": HesVendor.LANDIS_GYR.value,
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/hes/landis-gyr",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "region": "north-south"},
            "last_tested_at_utc": now - timedelta(minutes=12),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=12),
        },
        {
            "id": "ig_con_local_itron",
            "slug": "itron-openway-hes-local",
            "name": "Itron OpenWay HES",
            "category": ConnectionCategory.HES.value,
            "vendor": HesVendor.ITRON.value,
            "protocol": ConnectionProtocol.SOAP.value,
            "endpoint_url": "http://localhost:9100/hes/itron",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "region": "west"},
            "last_tested_at_utc": now - timedelta(minutes=14),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=14),
        },
        {
            "id": "ig_con_local_oracle_mdm",
            "slug": "oracle-mdm-local",
            "name": "Oracle Utilities MDM (Delivery Target)",
            "category": ConnectionCategory.MDM.value,
            "vendor": "oracle_mdm",
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/mdm/oracle",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "role": "delivery_consumer"},
            "last_tested_at_utc": now - timedelta(minutes=20),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=20),
        },
        {
            "id": "ig_con_local_maximo_eam",
            "slug": "maximo-eam-local",
            "name": "IBM Maximo EAM / WMS",
            "category": ConnectionCategory.EAM.value,
            "vendor": "ibm_maximo",
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/eam/maximo",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "role": "asset_work_management"},
            "last_tested_at_utc": now - timedelta(minutes=16),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=16),
        },
        {
            "id": "ig_con_local_siemens",
            "slug": "siemens-energyip-hes-local",
            "name": "Siemens EnergyIP HES",
            "category": ConnectionCategory.HES.value,
            "vendor": HesVendor.SIEMENS.value,
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/hes/siemens",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "region": "east"},
            "last_tested_at_utc": now - timedelta(minutes=13),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=13),
        },
        {
            "id": "ig_con_local_zonos",
            "slug": "zonos-dlms-hes-local",
            "name": "ZONOS DLMS HES",
            "category": ConnectionCategory.HES.value,
            "vendor": HesVendor.ZONOS.value,
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/hes/zonos",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "region": "south"},
            "last_tested_at_utc": now - timedelta(minutes=13),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=13),
        },
        {
            "id": "ig_con_local_itron_ee",
            "slug": "itron-ee-mdm-local",
            "name": "Itron EE MDM (SOAP Delivery Target)",
            "category": ConnectionCategory.MDM.value,
            "vendor": "itron_ee",
            "protocol": ConnectionProtocol.SOAP.value,
            "endpoint_url": "http://localhost:9100/mdm/itron-ee",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "role": "delivery_consumer"},
            "last_tested_at_utc": now - timedelta(minutes=19),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=19),
        },
        {
            "id": "ig_con_local_oms_core",
            "slug": "oms-core-local",
            "name": "OMS Core (Outage Receiver)",
            "category": ConnectionCategory.OMS.value,
            "vendor": "utility_oms",
            "protocol": ConnectionProtocol.REST.value,
            "endpoint_url": "http://localhost:9100/oms/core",
            "auth_type": ConnectionAuthType.NONE.value,
            "secret_ref": None,
            "mtls_cert_path": None,
            "status": ConnectionStatus.ACTIVE.value,
            "public_config_json": {"environment": "local", "role": "outage_management"},
            "last_tested_at_utc": now - timedelta(minutes=11),
            "last_test_status": ConnectionTestStatus.HEALTHY.value,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(minutes=11),
        },
    ]
    await session.execute(
        pg_insert(ConnectionRecord).values(connection_rows).on_conflict_do_nothing()
    )

    consumer_rows = [
        {
            "id": "ig_csm_local_001",
            "account_number": "ACCT-10001",
            "full_name": "Elena Rostova",
            "consumer_type": ConsumerType.RESIDENTIAL.value,
            "email": "elena.rostova@example-utility.test",
            "phone": "+1-512-555-0101",
            "billing_cycle": "CYCLE-01",
            "lifecycle_status": ConsumerLifecycleStatus.ACTIVE.value,
            "effective_from_utc": now - timedelta(days=90),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_csm_local_002",
            "account_number": "ACCT-10002",
            "full_name": "Marcus Vance",
            "consumer_type": ConsumerType.RESIDENTIAL.value,
            "email": "marcus.vance@example-utility.test",
            "phone": "+1-512-555-0102",
            "billing_cycle": "CYCLE-02",
            "lifecycle_status": ConsumerLifecycleStatus.ACTIVE.value,
            "effective_from_utc": now - timedelta(days=90),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_csm_local_003",
            "account_number": "ACCT-20001",
            "full_name": "Apex Solar Logistics Corp",
            "consumer_type": ConsumerType.COMMERCIAL.value,
            "email": "metering@apex-logistics.test",
            "phone": "+1-512-555-0200",
            "billing_cycle": "CYCLE-04",
            "lifecycle_status": ConsumerLifecycleStatus.ACTIVE.value,
            "effective_from_utc": now - timedelta(days=60),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
    ]
    await session.execute(pg_insert(ConsumerRecord).values(consumer_rows).on_conflict_do_nothing())

    premise_rows = [
        {
            "id": "ig_prm_local_001",
            "premise_code": "PRM-NORTH-1001",
            "street_address": "1042 Maple Ridge Dr",
            "city": "Austin",
            "state_region": "TX",
            "postal_code": "78758",
            "country_code": "US",
            "premise_type": PremiseType.RESIDENTIAL.value,
            "latitude": Decimal("30.382100"),
            "longitude": Decimal("-97.705200"),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_prm_local_002",
            "premise_code": "PRM-SOUTH-2001",
            "street_address": "512 Barton Creek Ln",
            "city": "Austin",
            "state_region": "TX",
            "postal_code": "78704",
            "country_code": "US",
            "premise_type": PremiseType.RESIDENTIAL.value,
            "latitude": Decimal("30.249800"),
            "longitude": Decimal("-97.768900"),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_prm_local_003",
            "premise_code": "PRM-NORTH-3001",
            "street_address": "8800 Burnet Tech Pkwy",
            "city": "Austin",
            "state_region": "TX",
            "postal_code": "78757",
            "country_code": "US",
            "premise_type": PremiseType.COMMERCIAL.value,
            "latitude": Decimal("30.371500"),
            "longitude": Decimal("-97.728100"),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
    ]
    await session.execute(pg_insert(PremiseRecord).values(premise_rows).on_conflict_do_nothing())

    service_point_rows = [
        {
            "id": "ig_svp_local_001",
            "service_point_code": "SP-NORTH-1001",
            "premise_code": "PRM-NORTH-1001",
            "account_number": "ACCT-10001",
            "commodity_type": CommodityType.ELECTRIC.value,
            "voltage_level": "240V",
            "service_class": "RES-STD",
            "lifecycle_status": ServicePointLifecycleStatus.ENERGIZED.value,
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_svp_local_002",
            "service_point_code": "SP-SOUTH-2001",
            "premise_code": "PRM-SOUTH-2001",
            "account_number": "ACCT-10002",
            "commodity_type": CommodityType.ELECTRIC.value,
            "voltage_level": "240V",
            "service_class": "RES-STD",
            "lifecycle_status": ServicePointLifecycleStatus.ENERGIZED.value,
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_svp_local_003",
            "service_point_code": "SP-NORTH-3001",
            "premise_code": "PRM-NORTH-3001",
            "account_number": "ACCT-20001",
            "commodity_type": CommodityType.ELECTRIC.value,
            "voltage_level": "480V",
            "service_class": "COM-SOLAR-NEM",
            "lifecycle_status": ServicePointLifecycleStatus.ENERGIZED.value,
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        },
    ]
    await session.execute(
        pg_insert(ServicePointRecord).values(service_point_rows).on_conflict_do_nothing()
    )

    meter_rows = [
        {
            "id": "ig_mtr_local_001",
            "meter_serial": "MTR-LG-10001",
            "service_point_code": "SP-NORTH-1001",
            "manufacturer": "Landis+Gyr",
            "model_code": "E650-S4x",
            "iana_timezone": "America/New_York",
            "multiplier": Decimal("1.000000"),
            "register_digits": 6,
            "is_solar_bidirectional": False,
            "lifecycle_status": MeterLifecycleStatus.ENERGIZED.value,
            "effective_from_utc": now - timedelta(days=90),
            "is_current": True,
            "source_connection_id": "ig_con_local_sap_isu",
        },
        {
            "id": "ig_mtr_local_002",
            "meter_serial": "MTR-LG-10002",
            "service_point_code": "SP-SOUTH-2001",
            "manufacturer": "Landis+Gyr",
            "model_code": "E650-S4x",
            "iana_timezone": "America/New_York",
            "multiplier": Decimal("1.000000"),
            "register_digits": 6,
            "is_solar_bidirectional": False,
            "lifecycle_status": MeterLifecycleStatus.ENERGIZED.value,
            "effective_from_utc": now - timedelta(days=90),
            "is_current": True,
            "source_connection_id": "ig_con_local_sap_isu",
        },
        {
            "id": "ig_mtr_local_003",
            "meter_serial": "MTR-IT-20001",
            "service_point_code": "SP-NORTH-3001",
            "manufacturer": "Itron",
            "model_code": "OpenWay-Riva",
            "iana_timezone": "America/Chicago",
            "multiplier": Decimal("1.000000"),
            "register_digits": 5,
            "is_solar_bidirectional": True,
            "lifecycle_status": MeterLifecycleStatus.ENERGIZED.value,
            "effective_from_utc": now - timedelta(days=60),
            "is_current": True,
            "source_connection_id": "ig_con_local_sap_isu",
        },
    ]
    await session.execute(pg_insert(MeterAssetRecord).values(meter_rows).on_conflict_do_nothing())

    hes_binding_rows = [
        {
            "id": "ig_mhb_local_001",
            "meter_serial": "MTR-LG-10001",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "hes_endpoint_key": "lg-north-hes",
            "hes_device_id": "DEV-LG-10001",
            "protocol": ConnectionProtocol.SFTP.value,
            "source_connection_id": "ig_con_local_landis_gyr",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_mhb_local_002",
            "meter_serial": "MTR-LG-10002",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "hes_endpoint_key": "lg-south-hes",
            "hes_device_id": "DEV-LG-10002",
            "protocol": ConnectionProtocol.SFTP.value,
            "source_connection_id": "ig_con_local_landis_gyr",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_mhb_local_003",
            "meter_serial": "MTR-IT-20001",
            "hes_vendor": HesVendor.ITRON.value,
            "hes_endpoint_key": "itron-west-hes",
            "hes_device_id": "DEV-IT-20001",
            "protocol": ConnectionProtocol.SOAP.value,
            "source_connection_id": "ig_con_local_itron",
            "updated_at_utc": now - timedelta(hours=1),
        },
    ]
    await session.execute(
        pg_insert(MeterHesBindingRecord).values(hes_binding_rows).on_conflict_do_nothing()
    )

    grid_topology_rows = [
        {
            "id": "ig_gtp_local_001",
            "service_point_code": "SP-NORTH-1001",
            "substation_id": "SUB-NORTH-01",
            "feeder_id": "FDR-NORTH-12",
            "transformer_id": "TX-401",
            "phase_configuration": PhaseConfiguration.A.value,
            "source_connection_id": "ig_con_local_esri_gis",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_gtp_local_002",
            "service_point_code": "SP-SOUTH-2001",
            "substation_id": "SUB-SOUTH-01",
            "feeder_id": "FDR-SOUTH-04",
            "transformer_id": "TX-402",
            "phase_configuration": PhaseConfiguration.B.value,
            "source_connection_id": "ig_con_local_esri_gis",
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_gtp_local_003",
            "service_point_code": "SP-NORTH-3001",
            "substation_id": "SUB-NORTH-01",
            "feeder_id": "FDR-NORTH-12",
            "transformer_id": "TX-401",
            "phase_configuration": PhaseConfiguration.ABC.value,
            "source_connection_id": "ig_con_local_esri_gis",
            "updated_at_utc": now - timedelta(hours=1),
        },
    ]
    await session.execute(
        pg_insert(GridTopologyRecord).values(grid_topology_rows).on_conflict_do_nothing()
    )

    # Seed deterministic simulator-aligned utility graph using the shared dev_server scale & seed
    # so local dev simulator Bronze drops and outage bursts match Postgres master data 100%.
    sim_world = UtilityAssetRegistry(
        scale=DEFAULT_LOCAL_SIMULATOR_SCALE,
        seed=DEFAULT_LOCAL_SIMULATOR_SEED,
    ).seed_alignment_records(count=DEFAULT_LOCAL_SIMULATOR_SCALE.meter_count)
    hes_conn_by_vendor = {
        HesVendor.LANDIS_GYR.value: "ig_con_local_landis_gyr",
        HesVendor.ITRON.value: "ig_con_local_itron",
        HesVendor.SIEMENS.value: "ig_con_local_siemens",
        HesVendor.ZONOS.value: "ig_con_local_zonos",
    }
    sim_consumers = [
        {
            "id": f"ig_csm_sim_{idx:03d}",
            "account_number": str(rec["account_number"]),
            "full_name": str(rec["full_name"]),
            "consumer_type": str(rec["consumer_type"]),
            "email": str(rec["email"]),
            "phone": str(rec["phone"]),
            "billing_cycle": str(rec["billing_cycle"]),
            "lifecycle_status": str(rec["lifecycle_status"]),
            "effective_from_utc": now - timedelta(days=90),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        }
        for idx, rec in enumerate(sim_world["Consumers"], start=1)
    ]
    await session.execute(pg_insert(ConsumerRecord).values(sim_consumers).on_conflict_do_nothing())

    sim_premises = [
        {
            "id": f"ig_prm_sim_{idx:03d}",
            "premise_code": str(rec["premise_code"]),
            "street_address": str(rec["street_address"]),
            "city": str(rec["city"]),
            "state_region": str(rec["state_region"]),
            "postal_code": str(rec["postal_code"]),
            "country_code": "US",
            "premise_type": str(rec["premise_type"]),
            "latitude": Decimal("30.300000"),
            "longitude": Decimal("-97.740000"),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        }
        for idx, rec in enumerate(sim_world["Premises"], start=1)
    ]
    await session.execute(pg_insert(PremiseRecord).values(sim_premises).on_conflict_do_nothing())

    sim_service_points = [
        {
            "id": f"ig_svp_sim_{idx:03d}",
            "service_point_code": str(rec["service_point_code"]),
            "premise_code": str(rec["premise_code"]),
            "account_number": str(rec["account_number"]),
            "commodity_type": str(rec["commodity_type"]),
            "voltage_level": str(rec["voltage_level"]),
            "service_class": "COM-STD" if rec["voltage_level"] == "480V" else "RES-STD",
            "lifecycle_status": str(rec["lifecycle_status"]),
            "source_connection_id": "ig_con_local_sap_isu",
            "updated_at_utc": now - timedelta(hours=1),
        }
        for idx, rec in enumerate(sim_world["ServicePoints"], start=1)
    ]
    await session.execute(
        pg_insert(ServicePointRecord).values(sim_service_points).on_conflict_do_nothing()
    )

    sim_meters = [
        {
            "id": f"ig_mtr_sim_{idx:03d}",
            "meter_serial": str(rec["meter_serial"]),
            "service_point_code": str(rec["service_point_code"]),
            "manufacturer": str(rec["manufacturer"]),
            "model_code": str(rec["model_code"]),
            "iana_timezone": str(rec["iana_timezone"]),
            "multiplier": Decimal(str(rec["multiplier"])),
            "register_digits": 6,
            "is_solar_bidirectional": bool(rec["is_solar_bidirectional"]),
            "lifecycle_status": str(rec["lifecycle_status"]),
            "effective_from_utc": now - timedelta(days=90),
            "is_current": True,
            "source_connection_id": "ig_con_local_maximo_eam",
        }
        for idx, rec in enumerate(sim_world["MeterAssets"], start=1)
    ]
    await session.execute(pg_insert(MeterAssetRecord).values(sim_meters).on_conflict_do_nothing())

    sim_bindings = [
        {
            "id": f"ig_mhb_sim_{idx:03d}",
            "meter_serial": str(rec["meter_serial"]),
            "hes_vendor": str(rec["hes_vendor"]),
            "hes_endpoint_key": str(rec["hes_endpoint_key"]),
            "hes_device_id": str(rec["hes_device_id"]),
            "protocol": str(rec["protocol"]),
            "source_connection_id": hes_conn_by_vendor[str(rec["hes_vendor"])],
            "updated_at_utc": now - timedelta(hours=1),
        }
        for idx, rec in enumerate(sim_world["MeterHesBindings"], start=1)
    ]
    await session.execute(
        pg_insert(MeterHesBindingRecord).values(sim_bindings).on_conflict_do_nothing()
    )

    sim_topology = [
        {
            "id": f"ig_gtp_sim_{idx:03d}",
            "service_point_code": str(rec["service_point_code"]),
            "substation_id": str(rec["substation_id"]),
            "feeder_id": str(rec["feeder_id"]),
            "transformer_id": str(rec["transformer_id"]),
            "phase_configuration": str(rec["phase_configuration"]),
            "source_connection_id": "ig_con_local_esri_gis",
            "updated_at_utc": now - timedelta(hours=1),
        }
        for idx, rec in enumerate(sim_world["GridTopology"], start=1)
    ]
    await session.execute(
        pg_insert(GridTopologyRecord).values(sim_topology).on_conflict_do_nothing()
    )

    service_order_rows = [
        {
            "id": "ig_sro_local_001",
            "external_order_id": "SAP-SO-9001",
            "service_point_id": "SP-NORTH-1001",
            "order_type": ServiceOrderType.REMOTE_CONNECT.value,
            "status": ServiceOrderStatus.DISPATCHED.value,
            "meter_serial": "MTR-LG-10001",
            "premise_id": "PRM-NORTH-1001",
            "correlation_id": "corr-sro-local-001",
            "source_connection_id": "ig_con_local_sap_isu",
            "requested_at_utc": now - timedelta(hours=2),
            "completed_at_utc": None,
            "updated_at_utc": now - timedelta(hours=2),
        },
        {
            "id": "ig_sro_local_002",
            "external_order_id": "SAP-SO-9002",
            "service_point_id": "SP-SOUTH-2001",
            "order_type": ServiceOrderType.METER_INSTALL.value,
            "status": ServiceOrderStatus.COMPLETED.value,
            "meter_serial": "MTR-IT-20001",
            "premise_id": "PRM-SOUTH-2001",
            "correlation_id": "corr-sro-local-002",
            "source_connection_id": "ig_con_local_sap_isu",
            "requested_at_utc": now - timedelta(hours=3),
            "completed_at_utc": now - timedelta(hours=2),
            "updated_at_utc": now - timedelta(hours=2),
        },
    ]
    await session.execute(
        pg_insert(ServiceOrderRecord).values(service_order_rows).on_conflict_do_nothing()
    )

    work_order_rows = [
        {
            "id": "ig_wko_local_001",
            "external_work_order_id": "SAP-WO-4101",
            "service_point_id": "SP-NORTH-3001",
            "work_type": "METER_EXCHANGE",
            "status": WorkOrderStatus.ASSIGNED.value,
            "priority": int(WorkOrderPriority.URGENT),
            "meter_serial": "MTR-LG-10002",
            "premise_id": "PRM-NORTH-3001",
            "assigned_crew": "CREW-NORTH-04",
            "correlation_id": "corr-wko-local-001",
            "source_connection_id": "ig_con_local_maximo_eam",
            "created_at_utc": now - timedelta(hours=2),
            "updated_at_utc": now - timedelta(hours=1),
        },
    ]
    await session.execute(
        pg_insert(WorkOrderRecord).values(work_order_rows).on_conflict_do_nothing()
    )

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

    meter_event_rows = [
        {
            "id": "ig_mev_local_001",
            "external_event_id": "ext-outage-feeder-north-12",
            "meter_serial": "MTR-LG-10001",
            "event_category": MeterEventCategory.OUTAGE.value,
            "event_type_code": "LAST_GASP",
            "service_point_id": "SP-NORTH-1001",
            "transformer_id": "TX-401",
            "feeder_id": "FDR-NORTH-12",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "severity": MeterEventSeverity.FEEDER.value,
            "status": MeterEventStatus.ESCALATED.value,
            "escalation_group_workflow_id": "outage-esc:FDR-NORTH-12",
            "detected_at_utc": now - timedelta(minutes=30),
            "escalated_at_utc": now - timedelta(minutes=24),
        },
        {
            "id": "ig_mev_local_002",
            "external_event_id": "ext-outage-meter-south-10002",
            "meter_serial": "MTR-LG-10002",
            "event_category": MeterEventCategory.OUTAGE.value,
            "event_type_code": "LAST_GASP",
            "service_point_id": "SP-SOUTH-2001",
            "transformer_id": "TX-402",
            "feeder_id": "FDR-SOUTH-04",
            "hes_vendor": HesVendor.LANDIS_GYR.value,
            "severity": MeterEventSeverity.SINGLE_METER.value,
            "status": MeterEventStatus.OPEN.value,
            "escalation_group_workflow_id": None,
            "detected_at_utc": now - timedelta(minutes=8),
            "escalated_at_utc": None,
        },
    ]
    await session.execute(
        pg_insert(MeterEventRecord).values(meter_event_rows).on_conflict_do_nothing()
    )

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
            "action": EnergyAuditAction.QUARANTINE_REPROCESS.value,
            "resource_type": "batch_manifest",
            "resource_id": "ig_bat_local_001",
            "reason": "Baseline local Utility Cell dataset seeded for manual cockpit testing.",
            "metadata_json": {"utility_id": "reference-sandbox", "env": "local"},
            "created_at_utc": now - timedelta(minutes=30),
        }
    ]
    await session.execute(pg_insert(AuditLogRecord).values(audit_rows).on_conflict_do_nothing())

    entity_rows = [
        {
            "id": "ig_ent_local_consumers",
            "connection_id": "ig_con_local_sap_isu",
            "source_entity_name": "Consumers",
            "canonical_entity_type": CanonicalSyncEntityType.CONSUMER.value,
            "is_enabled": True,
            "sync_mode": SyncMode.MANUAL.value,
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "sync_from": SyncFromWindow.ALL.value,
            "sync_from_at_utc": None,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "schema_json": {
                "primary_key": "account_number",
                "fields": [
                    {"name": "account_number", "field_type": "string", "nullable": False},
                    {"name": "full_name", "field_type": "string", "nullable": False},
                    {"name": "consumer_type", "field_type": "string", "nullable": False},
                    {"name": "email", "field_type": "string", "nullable": True},
                    {"name": "phone", "field_type": "string", "nullable": True},
                    {"name": "billing_cycle", "field_type": "string", "nullable": True},
                    {"name": "lifecycle_status", "field_type": "string", "nullable": False},
                ],
            },
            "checkpoint_cursor": None,
            "total_records_synced": 3,
            "last_synced_at_utc": now - timedelta(hours=1),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_ent_local_premises",
            "connection_id": "ig_con_local_sap_isu",
            "source_entity_name": "Premises",
            "canonical_entity_type": CanonicalSyncEntityType.PREMISE.value,
            "is_enabled": True,
            "sync_mode": SyncMode.MANUAL.value,
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "sync_from": SyncFromWindow.ALL.value,
            "sync_from_at_utc": None,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "schema_json": {
                "primary_key": "premise_code",
                "fields": [
                    {"name": "premise_code", "field_type": "string", "nullable": False},
                    {"name": "street_address", "field_type": "string", "nullable": True},
                    {"name": "city", "field_type": "string", "nullable": True},
                    {"name": "state_region", "field_type": "string", "nullable": True},
                    {"name": "postal_code", "field_type": "string", "nullable": True},
                    {"name": "premise_type", "field_type": "string", "nullable": True},
                ],
            },
            "checkpoint_cursor": None,
            "total_records_synced": 3,
            "last_synced_at_utc": now - timedelta(hours=1),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_ent_local_service_points",
            "connection_id": "ig_con_local_sap_isu",
            "source_entity_name": "ServicePoints",
            "canonical_entity_type": CanonicalSyncEntityType.SERVICE_POINT.value,
            "is_enabled": True,
            "sync_mode": SyncMode.MANUAL.value,
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "sync_from": SyncFromWindow.ALL.value,
            "sync_from_at_utc": None,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "schema_json": {
                "primary_key": "service_point_code",
                "fields": [
                    {"name": "service_point_code", "field_type": "string", "nullable": False},
                    {"name": "premise_code", "field_type": "string", "nullable": True},
                    {"name": "account_number", "field_type": "string", "nullable": True},
                    {"name": "commodity_type", "field_type": "string", "nullable": False},
                    {"name": "voltage_level", "field_type": "string", "nullable": True},
                    {"name": "lifecycle_status", "field_type": "string", "nullable": False},
                ],
            },
            "checkpoint_cursor": None,
            "total_records_synced": 3,
            "last_synced_at_utc": now - timedelta(hours=1),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_ent_local_meter_assets",
            "connection_id": "ig_con_local_maximo_eam",
            "source_entity_name": "MeterAssets",
            "canonical_entity_type": CanonicalSyncEntityType.METER_ASSET.value,
            "is_enabled": True,
            "sync_mode": SyncMode.MANUAL.value,
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "sync_from": SyncFromWindow.ALL.value,
            "sync_from_at_utc": None,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "schema_json": {
                "primary_key": "meter_serial",
                "cursor_field": "updated_at_utc",
                "fields": [
                    {"name": "meter_serial", "field_type": "string", "nullable": False},
                    {"name": "service_point_code", "field_type": "string", "nullable": True},
                    {"name": "manufacturer", "field_type": "string", "nullable": True},
                    {"name": "model_code", "field_type": "string", "nullable": True},
                    {"name": "iana_timezone", "field_type": "string", "nullable": False},
                    {"name": "multiplier", "field_type": "number", "nullable": False},
                    {"name": "lifecycle_status", "field_type": "string", "nullable": False},
                ],
            },
            "checkpoint_cursor": None,
            "total_records_synced": 3,
            "last_synced_at_utc": now - timedelta(hours=1),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_ent_local_work_orders",
            "connection_id": "ig_con_local_maximo_eam",
            "source_entity_name": "WorkOrders",
            "canonical_entity_type": CanonicalSyncEntityType.WORK_ORDER.value,
            "is_enabled": True,
            "sync_mode": SyncMode.MANUAL.value,
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "sync_from": SyncFromWindow.LAST_30D.value,
            "sync_from_at_utc": None,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "schema_json": {
                "primary_key": "external_work_order_id",
                "cursor_field": "updated_at_utc",
                "fields": [
                    {"name": "external_work_order_id", "field_type": "string", "nullable": False},
                    {"name": "service_point_id", "field_type": "string", "nullable": False},
                    {"name": "work_type", "field_type": "string", "nullable": False},
                    {"name": "status", "field_type": "string", "nullable": False},
                    {"name": "priority", "field_type": "integer", "nullable": False},
                    {"name": "meter_serial", "field_type": "string", "nullable": True},
                    {"name": "assigned_crew", "field_type": "string", "nullable": True},
                    {"name": "created_at_utc", "field_type": "timestamp", "nullable": False},
                    {"name": "updated_at_utc", "field_type": "timestamp", "nullable": False},
                ],
            },
            "checkpoint_cursor": None,
            "total_records_synced": 1,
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
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "sync_from": SyncFromWindow.LAST_30D.value,
            "sync_from_at_utc": None,
            "schedule_interval": None,
            "temporal_schedule_id": None,
            "schema_json": {
                "primary_key": "external_order_id",
                "cursor_field": "requested_at_utc",
                "fields": [
                    {"name": "external_order_id", "field_type": "string", "nullable": False},
                    {"name": "order_type", "field_type": "string", "nullable": False},
                    {"name": "service_point_id", "field_type": "string", "nullable": False},
                    {"name": "meter_serial", "field_type": "string", "nullable": True},
                    {"name": "status", "field_type": "string", "nullable": False},
                    {"name": "requested_at_utc", "field_type": "timestamp", "nullable": False},
                ],
            },
            "checkpoint_cursor": None,
            "total_records_synced": 2,
            "last_synced_at_utc": now - timedelta(hours=2),
            "updated_at_utc": now - timedelta(hours=2),
        },
        {
            "id": "ig_ent_local_grid_topology",
            "connection_id": "ig_con_local_esri_gis",
            "source_entity_name": "GridTopology",
            "canonical_entity_type": CanonicalSyncEntityType.GRID_TOPOLOGY.value,
            "is_enabled": True,
            "sync_mode": SyncMode.SCHEDULED.value,
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "sync_from": SyncFromWindow.ALL.value,
            "sync_from_at_utc": None,
            "schedule_interval": "1h",
            "temporal_schedule_id": None,
            "schema_json": {
                "primary_key": "service_point_code",
                "fields": [
                    {"name": "service_point_code", "field_type": "string", "nullable": False},
                    {"name": "substation_id", "field_type": "string", "nullable": True},
                    {"name": "feeder_id", "field_type": "string", "nullable": True},
                    {"name": "transformer_id", "field_type": "string", "nullable": True},
                    {"name": "phase_configuration", "field_type": "string", "nullable": True},
                ],
            },
            "checkpoint_cursor": None,
            "total_records_synced": 3,
            "last_synced_at_utc": now - timedelta(hours=1),
            "updated_at_utc": now - timedelta(hours=1),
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
            "sync_strategy": SyncStrategy.INCREMENTAL.value,
            "status": SyncRunStatus.COMPLETED.value,
            "temporal_workflow_id": "sync:ig_con_local_maximo_eam:ig_ent_local_meter_assets:seed",
            "correlation_id": "sync:maximo-eam-local:seed001",
            "records_fetched": 3,
            "records_synced": 3,
            "records_failed": 0,
            "error_detail": None,
            "started_at_utc": now - timedelta(hours=1, minutes=1),
            "completed_at_utc": now - timedelta(hours=1),
        }
    ]
    await session.execute(pg_insert(SyncRunRecord).values(sync_run_rows).on_conflict_do_nothing())

    webhook_endpoint_rows = [
        {
            "id": "ig_whk_local_sap_isu",
            "endpoint_slug": "sap-isu",
            "name": "SAP IS-U Inbound Webhook Gateway",
            "description": "Signed inbound webhook gateway for SAP IS-U transactional data updates.",
            "verification_strategy": VerificationStrategy.HMAC_SHA256.value,
            "primary_secret_ref": "sap_isu_webhook_hmac",
            "secondary_secret_ref": None,
            "allowed_mtls_subject": None,
            "secret_rotated_at_utc": None,
            "bound_connection_id": "ig_con_local_sap_isu",
            "is_active": True,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_whk_local_oracle_mdm",
            "endpoint_slug": "oracle-mdm",
            "name": "Oracle MDM Command & Data Gateway",
            "description": "Multiplexed DATA + COMMAND ingress endpoint for Oracle Utilities MDM.",
            "verification_strategy": VerificationStrategy.HMAC_SHA256.value,
            "primary_secret_ref": "oracle_mdm_webhook_hmac",
            "secondary_secret_ref": None,
            "allowed_mtls_subject": None,
            "secret_rotated_at_utc": None,
            "bound_connection_id": "ig_con_local_oracle_mdm",
            "is_active": True,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_whk_local_maximo_eam",
            "endpoint_slug": "maximo-eam",
            "name": "IBM Maximo EAM Webhook Gateway",
            "description": "Signed inbound webhook gateway for IBM Maximo work orders and meter assets.",
            "verification_strategy": VerificationStrategy.HMAC_SHA256.value,
            "primary_secret_ref": "maximo_eam_webhook_hmac",
            "secondary_secret_ref": None,
            "allowed_mtls_subject": None,
            "secret_rotated_at_utc": None,
            "bound_connection_id": "ig_con_local_maximo_eam",
            "is_active": True,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(hours=1),
        },
        {
            "id": "ig_whk_local_esri_gis",
            "endpoint_slug": "esri-gis",
            "name": "Esri ArcGIS Topology Webhook Gateway",
            "description": "Signed inbound webhook gateway for Esri ArcGIS grid topology updates.",
            "verification_strategy": VerificationStrategy.HMAC_SHA256.value,
            "primary_secret_ref": "esri_gis_webhook_hmac",
            "secondary_secret_ref": None,
            "allowed_mtls_subject": None,
            "secret_rotated_at_utc": None,
            "bound_connection_id": "ig_con_local_esri_gis",
            "is_active": True,
            "created_at_utc": now - timedelta(days=7),
            "updated_at_utc": now - timedelta(hours=1),
        },
    ]
    await session.execute(
        pg_insert(WebhookEndpointRecord).values(webhook_endpoint_rows).on_conflict_do_nothing()
    )
    webhook_route_rows = [
        {
            "id": "ig_whr_local_sap_so",
            "endpoint_id": "ig_whk_local_sap_isu",
            "event_pattern": "*",
            "payload_semantic": PayloadSemantic.DATA.value,
            "dispatch_mode": WebhookDispatchMode.SYNC_ENTITY.value,
            "target_ref": "ig_ent_local_service_orders",
            "correlation_key_path": None,
            "priority": 100,
            "is_active": True,
            "created_at_utc": now - timedelta(days=7),
        },
        {
            # Staged inactive until energy.RemoteDisconnectBatchWorkflow is registered in UC-02 Phase 2.
            "id": "ig_whr_local_mdm_disconnect",
            "endpoint_id": "ig_whk_local_oracle_mdm",
            "event_pattern": "meter.remote_disconnect",
            "payload_semantic": PayloadSemantic.COMMAND.value,
            "dispatch_mode": WebhookDispatchMode.START_WORKFLOW.value,
            "target_ref": "energy.RemoteDisconnectBatchWorkflow",
            "correlation_key_path": None,
            "priority": 10,
            "is_active": False,
            "created_at_utc": now - timedelta(days=7),
        },
    ]
    await session.execute(
        pg_insert(WebhookEventRouteRecord).values(webhook_route_rows).on_conflict_do_nothing()
    )

    notification_record_rows = [
        {
            "id": "ntf_local_outage_001",
            "event_type": "energy.outage.escalated",
            "category": AlertCategory.OUTAGE.value,
            "severity": NotificationSeverity.CRITICAL.value,
            "title": "[CRITICAL] Feeder FDR-NORTH-12 Outage Escalated to OMS",
            "body": "Transformer TX-401 / Feeder FDR-NORTH-12 exceeded feeder outage threshold. Escalated via outage-esc:FDR-NORTH-12.",
            "dedup_key": "outage:FDR-NORTH-12",
            "idempotency_key": "seed-ntf-outage-001",
            "source_service": "energy.OutageEscalationSweepWorkflow",
            "correlation_id": "outage-esc:FDR-NORTH-12",
            "deep_link_path": "/explorer?entityKey=meter_events&q=FDR-NORTH-12",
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
            "body": "Landis+Gyr AMI batch ig_bat_local_001 flagged 3 intervals for negative consumption / clock drift during interval validation.",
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
            "id": "ndl_local_outage_inapp",
            "notification_id": "ntf_local_outage_001",
            "route_id": "nrt_local_outage_inapp",
            "route_name": "Outage Escalations (Cockpit Inbox)",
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
            "id": "ndl_local_outage_001",
            "notification_id": "ntf_local_outage_001",
            "route_id": "nrt_local_outage_sink",
            "route_name": "Outage Escalations (Local Dev Sink)",
            "channel": NotificationChannel.LOCAL_SINK.value,
            "status": NotificationDeliveryStatus.DELIVERED.value,
            "attempt_count": 1,
            "http_status": 200,
            "error_code": None,
            "error_message": None,
            "external_message_id": "local-sink:ndl_local_outage_001",
            "last_attempt_at": now - timedelta(minutes=24),
            "delivered_at": now - timedelta(minutes=24),
            "created_at": now - timedelta(minutes=24),
        },
        {
            "id": "ndl_local_outage_wh_fail",
            "notification_id": "ntf_local_outage_001",
            "route_id": None,
            "route_name": "PagerDuty On-Call Dispatch",
            "channel": NotificationChannel.PAGERDUTY.value,
            "status": NotificationDeliveryStatus.FAILED.value,
            "attempt_count": 3,
            "http_status": 503,
            "error_code": "PAGERDUTY_HTTP_503",
            "error_message": "PagerDuty endpoint returned retryable HTTP 503 during peak outage burst window.",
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


class BootstrapMode(StrEnum):
    """Explicit mode separating Day-0 platform config bootstrap from opt-in demo data seeding."""

    CONFIG = "config"
    DEMO = "demo"


_LOCAL_DEV_WEBHOOK_SECRETS: dict[str, str] = {
    "sap_isu_webhook_hmac": "local-dev-sap-webhook-hmac-secret",
    "maximo_eam_webhook_hmac": "local-dev-maximo-webhook-hmac-secret",
    "esri_gis_webhook_hmac": "local-dev-esri-webhook-hmac-secret",
    "oracle_mdm_webhook_hmac": "local-dev-oracle-mdm-webhook-hmac-secret",
}


async def _seed_default_platform_config(session: AsyncSession) -> None:
    """Insert idempotent Day-0 platform configuration (default alert rules; zero business data)."""
    now = datetime.now(UTC)
    notification_route_rows: list[dict[str, object]] = [
        {
            "id": "nrt_local_outage_inapp",
            "name": "Outage Escalations (In-App)",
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
            "name": "Outage Escalations (Local Dev Sink)",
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
            "name": "Quarantine Threshold Breach (In-App)",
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
    default_disconnect_policy = {
        "id": "ig_pol_default_credit_disconnect",
        "policy_key": "credit_disconnect_default",
        "name": "Residential Credit Disconnect",
        "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
        "description": "Default credit-driven remote meter disconnection policy.",
        "scope_json": {"tariff_class": "RESIDENTIAL"},
        "config_json": {
            "iana_timezone": "Asia/Kolkata",
            "allowed_weekdays": [0, 1, 2, 3, 4],
            "allowed_window_start_local": "09:00",
            "allowed_window_end_local": "16:00",
            "friday_cutoff_local": "13:00",
            "happy_hour_blackouts": [
                {"start_local": "13:00", "end_local": "14:00", "label": "Midday Peak Happy Hour"}
            ],
            "block_holidays": True,
            "block_day_before_holiday": True,
            "block_moratoriums": True,
            "require_payment_recheck": True,
            "block_life_support": True,
            "block_critical_consumers": True,
            "block_active_dispute": True,
            "block_active_outage": True,
            "default_command_ttl_minutes": 240,
            "cancel_hes_on_expiry": True,
            "max_commands_per_hes_per_min": 500,
        },
        "version": 1,
        "is_active": True,
        "updated_by": "SYSTEM",
        "created_at_utc": now,
        "updated_at_utc": now,
    }
    await session.execute(
        pg_insert(PolicyRecord).values([default_disconnect_policy]).on_conflict_do_nothing()
    )


async def bootstrap_local_cell_config(settings: RuntimeSettings) -> Path:
    """Initialize Day-0 local cell config: mTLS certs, webhook secrets, empty S3 bucket & default alert rules."""
    mtls_dir = settings.mtls_dir or (settings.secrets_dir / "mtls")
    cert_path = await asyncio.to_thread(
        build_dev_mtls_bundle, mtls_dir, utility_id=settings.instance_id
    )
    if settings.secrets_dir is not None:
        settings.secrets_dir.mkdir(parents=True, exist_ok=True)
        for key_name, secret_val in _LOCAL_DEV_WEBHOOK_SECRETS.items():
            wh_secret_file = settings.secrets_dir / key_name
            if not wh_secret_file.is_file():
                wh_secret_file.write_text(secret_val, encoding="utf-8")
    await _ensure_s3_bucket_exists(settings)

    db_provider = DatabaseProvider.from_url(settings.database_url)
    try:
        async with db_provider.session() as session:
            await _seed_default_platform_config(session)
            await session.commit()
    finally:
        await db_provider.close()

    logger.info(
        "local_cell_config_bootstrapped",
        utility_id=settings.instance_id,
        mtls_cert_path=str(cert_path),
    )
    return cert_path


async def seed_local_cell(settings: RuntimeSettings) -> Path:
    """Seed Day-0 platform config plus opt-in demo connections, S3 artifacts, and utility records."""
    cert_path = await bootstrap_local_cell_config(settings)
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
        utility_id=settings.instance_id,
        mtls_cert_path=str(cert_path),
        artifact_count=len(digests),
    )
    return cert_path


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint initializing Day-0 platform config or seeding opt-in demo data."""
    parser = argparse.ArgumentParser(
        description="Bootstrap Day-0 platform config or seed opt-in demo data for the local Utility Cell."
    )
    parser.add_argument(
        "--mode",
        choices=[m.value for m in BootstrapMode],
        default=BootstrapMode.DEMO.value,
        help="config: Day-0 certs/bucket/default alert routes (0 business rows); demo (default for db:seed): also load demo connections & data.",
    )
    parsed = parser.parse_args(argv)
    mode = BootstrapMode(str(parsed.mode))
    settings = RuntimeSettings.from_env()
    if mode is BootstrapMode.CONFIG:
        cert_path = asyncio.run(bootstrap_local_cell_config(settings))
        sys.stdout.write(
            "Local Utility Cell Day-0 platform config bootstrapped (0 connections, 0 business rows).\n"
            f"- mTLS dev cert: {cert_path}\n"
            f"- Webhook secrets: {', '.join(sorted(_LOCAL_DEV_WEBHOOK_SECRETS))}\n"
            "- Default notification routes: 5 platform alert rules initialized\n"
            "- Opt-in demo data: run `pnpm db:seed` if you want sample connections and records\n"
        )
        return 0
    cert_path = asyncio.run(seed_local_cell(settings))
    sys.stdout.write(
        "Local Utility Cell demo data seeded cleanly.\n"
        f"- mTLS dev cert: {cert_path}\n"
        "- Batches: ig_bat_local_001 (NORMALIZED + 3 quarantine rows), ig_bat_local_002 (DELIVERED + gzip)\n"
        "- Extraction Jobs: ig_job_local_001 (PARTIAL_SLA, failed slice ig_slc_local_003), ig_job_local_002 (COMPLETED)\n"
        "- Deliveries: ig_dlv_local_001 (FAILED 503 - replayable), ig_dlv_local_002 (DELIVERED)\n"
        "- Meter Events: ig_mev_local_001 (OUTAGE ESCALATED FDR-NORTH-12), ig_mev_local_002 (OUTAGE OPEN SINGLE_METER)\n"
        "- Local Keycloak OIDC Logins (password: integrena123): admin@utility.local, operator@utility.local, viewer@utility.local\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
