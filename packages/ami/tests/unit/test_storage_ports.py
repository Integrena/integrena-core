"""Pure unit tests for integrena-ami hexagonal ports, key builders, and import isolation."""

from __future__ import annotations

import subprocess
import sys
from datetime import UTC, datetime

import pytest

from integrena_ami import (
    BatchIngestContext,
    CompressionCodec,
    DecompressionLimits,
    SilverCommitReceipt,
    StorageLayer,
    build_partitioned_key,
)
from integrena_canonical import HesVendor, ProfileType


@pytest.mark.unit
def test_batch_ingest_context_defaults_to_interval_load() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_001",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_west",
        source_filename="zonos_2026_10_31.json",
        default_meter_serial="MTR-9001",
    )
    assert ctx.default_profile_type is ProfileType.INTERVAL_LOAD
    assert ctx.default_meter_serial == "MTR-9001"


@pytest.mark.unit
def test_silver_commit_receipt_preserves_counts() -> None:
    receipt = SilverCommitReceipt(
        batch_id="ig_bat_001",
        sink_name="iceberg",
        committed_rows=250_000,
        snapshot_ref="snap_42",
    )
    assert receipt.committed_rows == 250_000
    assert receipt.sink_name == "iceberg"


@pytest.mark.unit
def test_decompression_limits_rejects_non_positive_max_bytes() -> None:
    with pytest.raises(ValueError, match="max_output_bytes"):
        DecompressionLimits(max_output_bytes=0)


@pytest.mark.unit
def test_decompression_limits_rejects_non_finite_ratio() -> None:
    with pytest.raises(ValueError, match="max_compression_ratio"):
        DecompressionLimits(max_compression_ratio=float("inf"))


@pytest.mark.unit
def test_build_partitioned_key_rejects_extension_traversal() -> None:
    bad = build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="zonos",
        batch_id="ig_bat_1",
        extension="../../etc/passwd",
    )
    assert bad.is_err
    assert bad.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
def test_build_partitioned_key_rejects_nested_stream_segment() -> None:
    bad_stream = build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="zonos/nested",
        batch_id="ig_bat_1",
        extension="json",
    )
    assert bad_stream.is_err
    assert bad_stream.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
def test_build_partitioned_key_rejects_dot_segment() -> None:
    bad_dot = build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name=".",
        batch_id="ig_bat_1",
        extension="json",
    )
    assert bad_dot.is_err
    assert bad_dot.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
def test_build_partitioned_key_rejects_naive_partition_timestamp() -> None:
    bad_ts = build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="zonos",
        batch_id="ig_bat_1",
        extension="json",
        partition_date_utc=datetime(2026, 11, 1, 0, 0),
    )
    assert bad_ts.is_err
    assert bad_ts.unwrap_err().code == "NAIVE_TIMESTAMP"


@pytest.mark.unit
def test_build_partitioned_key_appends_gzip_suffix_when_extension_is_mygz() -> None:
    key = build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="zonos",
        batch_id="ig_bat_1",
        extension="mygz",
        compression=CompressionCodec.GZIP,
        partition_date_utc=datetime(2026, 11, 1, 0, 0, tzinfo=UTC),
    ).unwrap()
    assert key == "bronze/zonos/2026-11-01/ig_bat_1.mygz.gz"


@pytest.mark.unit
def test_ami_engine_imports_zero_connector_adapters() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, integrena_ami, integrena_ami.ports, integrena_ami.vee, "
                "integrena_ami.pipeline; "
                "forbidden = ('obstore', 'pyiceberg', 'duckdb', 'lxml', 'httpx', 'zstandard', "
                "'sqlalchemy', 'integrena_connectors'); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, f'Unexpected connector imports: {loaded}'"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
