"""Regression unit tests for Phase 2 BatchManifest and ObisMappingRegistry invariants."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    MeterAssetVeeSnapshot,
    MeterHesBinding,
    ObisMapping,
    ObisMappingRegistry,
    ReadingKind,
)


def _sample_received(raw_row_count: int = 10) -> BatchManifest:
    return BatchManifest.received(
        hes_vendor="zonos",
        hes_endpoint_key="zonos_west",
        bronze_uri="memory://cell/bronze/b1.json",
        bronze_sha256="a" * 64,
        bronze_bytes=128,
        raw_row_count=raw_row_count,
        received_at_utc=datetime(2026, 10, 31, tzinfo=UTC),
    ).unwrap()


@pytest.mark.unit
def test_batch_manifest_received_rejects_blank_metadata() -> None:
    res = BatchManifest.received(
        hes_vendor="   ",
        hes_endpoint_key="zonos_west",
        bronze_uri="memory://cell/bronze/b1.json",
        bronze_sha256="a" * 64,
        bronze_bytes=10,
        raw_row_count=1,
        received_at_utc=datetime(2026, 10, 31, tzinfo=UTC),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_BATCH_METADATA"


@pytest.mark.unit
def test_batch_manifest_mark_normalized_rejects_negative_counts() -> None:
    manifest = _sample_received(raw_row_count=10).mark_processing().unwrap()
    res = manifest.mark_normalized(
        silver_uri="memory://cell/silver/b1.parquet",
        quarantine_uri=None,
        valid_row_count=15,
        quarantined_row_count=-5,
        duplicate_row_count=0,
        normalized_at_utc=datetime(2026, 10, 31, 0, 5, tzinfo=UTC),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_BATCH_METRICS"


@pytest.mark.unit
def test_batch_manifest_mark_normalized_rejects_naive_timestamp() -> None:
    manifest = _sample_received(raw_row_count=10).mark_processing().unwrap()
    res = manifest.mark_normalized(
        silver_uri="memory://cell/silver/b1.parquet",
        quarantine_uri=None,
        valid_row_count=10,
        quarantined_row_count=0,
        duplicate_row_count=0,
        normalized_at_utc=datetime(2026, 10, 31, 0, 5),
    )
    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


@pytest.mark.unit
def test_batch_manifest_mark_normalized_allows_none_silver_uri_when_zero_valid_rows() -> None:
    manifest = _sample_received(raw_row_count=3).mark_processing().unwrap()
    norm = manifest.mark_normalized(
        silver_uri=None,
        quarantine_uri="memory://cell/quarantine/b1.parquet",
        valid_row_count=0,
        quarantined_row_count=3,
        duplicate_row_count=0,
        normalized_at_utc=datetime(2026, 10, 31, 0, 5, tzinfo=UTC),
    ).unwrap()
    assert norm.status is BatchStatus.NORMALIZED
    assert norm.silver_uri is None

    blank_when_valid = manifest.mark_normalized(
        silver_uri="   ",
        quarantine_uri=None,
        valid_row_count=3,
        quarantined_row_count=0,
        duplicate_row_count=0,
        normalized_at_utc=datetime(2026, 10, 31, 0, 5, tzinfo=UTC),
    )
    assert blank_when_valid.is_err
    assert blank_when_valid.unwrap_err().code == "INVALID_SILVER_URI"


@pytest.mark.unit
def test_batch_manifest_with_raw_row_count_rejects_completed_manifest() -> None:
    manifest = _sample_received(raw_row_count=2).mark_processing().unwrap()
    norm = manifest.mark_normalized(
        silver_uri="memory://cell/silver/b1.parquet",
        quarantine_uri=None,
        valid_row_count=2,
        quarantined_row_count=0,
        duplicate_row_count=0,
        normalized_at_utc=datetime(2026, 10, 31, 0, 5, tzinfo=UTC),
    ).unwrap()
    res = norm.with_raw_row_count(5)
    assert res.is_err
    assert res.unwrap_err().code == "ILLEGAL_BATCH_TRANSITION"


@pytest.mark.unit
def test_obis_registry_init_canonicalizes_short_obis_codes() -> None:
    registry = ObisMappingRegistry(
        (
            ObisMapping(
                obis_code="1-0:1.8.0",
                reading_kind=ReadingKind.ACTIVE_ENERGY_IMPORT,
                unit="kWh",
                tariff_tier=0,
                description="Import",
            ),
        )
    )
    resolved = registry.resolve("1-0:1.8.0").unwrap()
    assert resolved.obis_code == "1-0:1.8.0*255"

    with pytest.raises(ValueError, match="Malformed OBIS"):
        ObisMappingRegistry(
            (
                ObisMapping(
                    obis_code="NOT-OBIS",
                    reading_kind=ReadingKind.ACTIVE_ENERGY_IMPORT,
                    unit="kWh",
                    tariff_tier=0,
                    description="Bad",
                ),
            )
        )


@pytest.mark.unit
@pytest.mark.parametrize("bad_protocol", ["TELNET", "", "   "])
def test_meter_hes_binding_rejects_unsupported_protocol(bad_protocol: str) -> None:
    res = MeterHesBinding.create(
        meter_serial="MTR-100",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-1",
        hes_device_id="DEV-100",
        protocol=bad_protocol,
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_HES_PROTOCOL"


@pytest.mark.unit
def test_meter_asset_vee_snapshot_rejects_invalid_invariants() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="effective_from_utc must be timezone-aware"):
        MeterAssetVeeSnapshot(
            meter_serial="MTR-1",
            iana_timezone="America/Chicago",
            effective_from_utc=datetime(2026, 12, 1, 0, 0),
        )
    with pytest.raises(ValueError, match="strictly after effective_from_utc"):
        MeterAssetVeeSnapshot(
            meter_serial="MTR-1",
            iana_timezone="America/Chicago",
            effective_from_utc=t0,
            effective_to_utc=t0,
        )
    with pytest.raises(ValueError, match="multiplier"):
        MeterAssetVeeSnapshot(
            meter_serial="MTR-1",
            iana_timezone="America/Chicago",
            effective_from_utc=t0,
            multiplier=Decimal("0"),
        )
    with pytest.raises(ValueError, match="register_digits"):
        MeterAssetVeeSnapshot(
            meter_serial="MTR-1",
            iana_timezone="America/Chicago",
            effective_from_utc=t0,
            register_digits=3,
        )
