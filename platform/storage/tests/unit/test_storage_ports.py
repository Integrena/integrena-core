"""Pure unit tests for platform/storage hexagonal ports, key builders, and import isolation."""

from __future__ import annotations

import subprocess
import sys
from datetime import UTC, datetime

import pytest

from storage import (
    CompressionCodec,
    DecompressionLimits,
    StorageLayer,
    build_partitioned_key,
)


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
        stream_name="events",
        batch_id="ig_bat_1",
        extension="../../etc/passwd",
    )
    assert bad.is_err
    assert bad.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
def test_build_partitioned_key_rejects_nested_stream_segment() -> None:
    bad_stream = build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="events/nested",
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
        stream_name="events",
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
        stream_name="events",
        batch_id="ig_bat_1",
        extension="mygz",
        compression=CompressionCodec.GZIP,
        partition_date_utc=datetime(2026, 11, 1, 0, 0, tzinfo=UTC),
    ).unwrap()
    assert key == "bronze/events/2026-11-01/ig_bat_1.mygz.gz"


@pytest.mark.unit
def test_storage_top_level_and_ports_import_zero_heavy_sdks() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, storage, storage.ports; "
                "forbidden = ('obstore', 'pyarrow', 'structlog', 'pyiceberg', 'duckdb', "
                "'lxml', 'httpx', 'zstandard', 'sqlalchemy', 'http_client', 'sftp'); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, f'Unexpected SDK imports: {loaded}'"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.unit
def test_storage_codecs_imports_zero_adapter_sdks() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, storage.ports, storage.codecs; "
                "forbidden = ('obstore', 'pyiceberg', 'duckdb', 'lxml', 'httpx', 'zstandard', "
                "'sqlalchemy', 'http_client', 'sftp'); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, f'Unexpected adapter imports: {loaded}'"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
