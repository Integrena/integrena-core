"""Pure unit tests for explicit dot-notation SQLAlchemy Data Mappers."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from integrena_canonical import BatchManifest, HesVendor, MeterAsset
from integrena_runtime.db import (
    batch_manifest_to_domain,
    batch_manifest_to_record,
    meter_asset_to_domain,
    meter_asset_to_record,
)


def test_meter_asset_mapper_round_trips_all_fields() -> None:
    asset = MeterAsset.create(
        meter_serial="ZNS-7788",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-7788",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=datetime(2026, 10, 1, 0, 0, tzinfo=UTC),
        service_point_id="SP-7788",
        premise_id="PRM-10",
        sap_equipment_id="SAP-EQ-9",
        transformer_id="TX-44",
        feeder_id="FDR-11",
        multiplier=Decimal("2.500000"),
        register_digits=6,
        is_solar_bidirectional=True,
        external_ids={"cis": "CIS-77"},
    ).unwrap()

    orm_record = meter_asset_to_record(asset)
    restored = meter_asset_to_domain(orm_record)
    assert restored == asset


def test_batch_manifest_mapper_round_trips_normalized_batch() -> None:
    received = BatchManifest.received(
        hes_vendor=HesVendor.ITRON.value,
        hes_endpoint_key="itron_east",
        bronze_uri="s3://integrena-data/bronze/itron/raw.xml",
        bronze_sha256="b" * 64,
        bronze_bytes=4096,
        raw_row_count=500,
        received_at_utc=datetime(2026, 10, 31, 1, 0, tzinfo=UTC),
        correlation_id="corr-500",
    ).unwrap()
    normalized = received.mark_normalized(
        silver_uri="s3://integrena-data/silver/itron/data.parquet",
        quarantine_uri="s3://integrena-data/quarantine/itron/q.parquet",
        valid_row_count=480,
        quarantined_row_count=15,
        duplicate_row_count=5,
        normalized_at_utc=datetime(2026, 10, 31, 1, 5, tzinfo=UTC),
    ).unwrap()

    orm_record = batch_manifest_to_record(normalized)
    restored = batch_manifest_to_domain(orm_record)
    assert restored == normalized
