"""Unit tests for cloud-agnostic object storage connector adapters (Filesystem & Obstore)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from storage import (
    CompressionCodec,
    StorageLayer,
)
from storage.adapters import (
    FileSystemObjectStorage,
    ObstoreObjectStorage,
)
from storage.codecs import StorageCodec


@pytest.mark.unit
async def test_filesystem_storage_reads_exact_byte_range(tmp_path: Path) -> None:
    store = FileSystemObjectStorage(tmp_path)
    payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    uri = (await store.put_bytes("bronze/events/2026-11-01/bat_01.json", payload)).unwrap()

    assert uri.startswith("file://")
    assert (await store.exists(uri)).unwrap() is True
    assert (await store.get_bytes(uri)).unwrap() == payload
    assert (await store.get_byte_range(uri, offset=10, length=6)).unwrap() == b"ABCDEF"
    assert (await store.get_byte_range(uri, offset=0, length=0)).unwrap() == b""
    assert (await store.iter_keys("bronze/events")).unwrap() == (
        "bronze/events/2026-11-01/bat_01.json",
    )
    assert (await store.iter_keys(f"file://{tmp_path}/bronze/events")).unwrap() == (
        "bronze/events/2026-11-01/bat_01.json",
    )
    assert (await store.delete(uri)).unwrap() is True
    assert (await store.exists(uri)).unwrap() is False


@pytest.mark.unit
async def test_filesystem_storage_blocks_cwe22_traversal(tmp_path: Path) -> None:
    store = FileSystemObjectStorage(tmp_path)
    assert (
        await store.put_bytes("../../etc/passwd", b"blocked")
    ).unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"
    assert (
        await store.get_bytes("bronze/bad\x00path.json")
    ).unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"
    assert (await store.put_bytes("", b"root")).unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
async def test_filesystem_storage_blocks_encoded_null_backslash_dot_remote_file_uri(
    tmp_path: Path,
) -> None:
    store = FileSystemObjectStorage(tmp_path)
    for bad_key in (
        f"file://{tmp_path}/bronze/bad%00.json",
        f"file://{tmp_path}/bronze/bad%5cwin.json",
        f"file://{tmp_path}/bronze/a.json?sig=1",
        f"file://{tmp_path}/bronze/a.json#frag",
        "file://evilhost/bronze/a.json",
        "/etc/passwd",
        ".",
        "bronze/./a.json",
    ):
        res = await store.get_bytes(bad_key)
        assert res.is_err, f"Expected PATH_TRAVERSAL_BLOCKED for {bad_key!r}"
        assert res.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
async def test_filesystem_storage_excludes_symlinks_from_iter_keys(tmp_path: Path) -> None:
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"secret")
    root = tmp_path / "cell_store"
    store = FileSystemObjectStorage(root)
    (await store.put_bytes("bronze/ok.txt", b"safe")).unwrap()
    (root / "bronze" / "escape_link.txt").symlink_to(outside)

    keys = (await store.iter_keys("bronze")).unwrap()
    assert keys == ("bronze/ok.txt",)


@pytest.mark.unit
async def test_filesystem_storage_keeps_visible_tmp_objects_hides_dot_staging_files(
    tmp_path: Path,
) -> None:
    store = FileSystemObjectStorage(tmp_path)
    (await store.put_bytes("bronze/visible.tmp", b"real-object")).unwrap()
    (tmp_path / "bronze" / ".atomic.123.tmp").write_bytes(b"staging")

    keys = (await store.iter_keys("bronze")).unwrap()
    assert keys == ("bronze/visible.tmp",)


@pytest.mark.unit
async def test_filesystem_storage_streams_partitioned_zstd_payload(tmp_path: Path) -> None:
    store = FileSystemObjectStorage(tmp_path)
    raw = b'{"record":"ITEM-FS"}\n' * 40
    uri = (
        await store.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="events",
            batch_id="ig_bat_fs_1",
            data=raw,
            extension="json",
            compression=CompressionCodec.ZSTD,
            partition_date_utc=datetime(2026, 11, 1, tzinfo=UTC),
        )
    ).unwrap()
    stream = (await store.open_read_stream(uri)).unwrap()
    collected = bytearray()
    async for chunk_res in StorageCodec.iter_decompress_stream(stream, CompressionCodec.ZSTD):
        collected.extend(chunk_res.unwrap())
    assert bytes(collected) == raw


@pytest.mark.unit
async def test_filesystem_storage_returns_typed_errors_for_missing_objects(tmp_path: Path) -> None:
    store = FileSystemObjectStorage(tmp_path)
    assert (await store.get_bytes("bronze/missing.bin")).unwrap_err().code == "OBJECT_NOT_FOUND"
    assert (
        await store.get_byte_range("bronze/missing.bin", offset=-1, length=5)
    ).unwrap_err().code == "INVALID_BYTE_RANGE"
    assert (
        await store.open_read_stream("bronze/missing.bin")
    ).unwrap_err().code == "OBJECT_NOT_FOUND"
    assert (
        await store.put_bytes("s3://wrong-scheme/a.bin", b"x")
    ).unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
async def test_obstore_memory_adapter_blocks_cross_bucket_hijacking() -> None:
    store = ObstoreObjectStorage.from_url("memory://cell-a")
    assert store.base_uri == "memory://cell-a"
    uri = (
        await store.put_bytes("bronze/partner_a/2026-11-01/b1.json", b'[{"id":1},{"id":2}]')
    ).unwrap()
    assert uri == "memory://cell-a/bronze/partner_a/2026-11-01/b1.json"
    assert (await store.get_byte_range(uri, offset=10, length=8)).unwrap() == b'{"id":2}'

    for bad in (
        "s3://other-cell-bucket/bronze/partner_a/2026-11-01/b1.json",
        "memory://cell-a/bronze/bad%00.json",
        "memory://cell-a/bronze/bad%5c.json",
        "memory://cell-a/bronze/a.json?x=1",
        "memory://cell-a/bronze/a.json#frag",
        "/leading/slash.json",
        "bronze/./dot.json",
    ):
        hijack = await store.get_bytes(bad)
        assert hijack.is_err, f"Expected PATH_TRAVERSAL_BLOCKED for {bad!r}"
        assert hijack.unwrap_err().code == "PATH_TRAVERSAL_BLOCKED"


@pytest.mark.unit
def test_obstore_from_url_rejects_empty_file_uri() -> None:
    with pytest.raises(ValueError, match="absolute path"):
        ObstoreObjectStorage.from_url("file://")


@pytest.mark.unit
async def test_storage_adapters_share_past_eof_byte_range_parity(tmp_path: Path) -> None:
    fs_store = FileSystemObjectStorage(tmp_path / "fs")
    mem_store = ObstoreObjectStorage.in_memory()
    for store in (fs_store, mem_store):
        uri = (await store.put_bytes("bronze/small.bin", b"hello")).unwrap()
        assert (await store.get_byte_range(uri, offset=100, length=10)).unwrap() == b""
        assert (await store.get_byte_range(uri, offset=2, length=100)).unwrap() == b"llo"


@pytest.mark.unit
async def test_obstore_local_url_adapter_roundtrip(tmp_path: Path) -> None:
    store = ObstoreObjectStorage.from_url(f"file://{tmp_path}")
    raw = b"record_id,amount\nREC-1,4.5\n"
    uri = (
        await store.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="partner_b",
            batch_id="ig_bat_l1",
            data=raw,
            extension="csv",
            compression=CompressionCodec.GZIP,
            partition_date_utc=datetime(2026, 11, 1, tzinfo=UTC),
        )
    ).unwrap()
    assert (await store.exists(uri)).unwrap() is True
    stream = (await store.open_read_stream(uri)).unwrap()
    out = bytearray()
    async for chunk_res in StorageCodec.iter_decompress_stream(stream, CompressionCodec.GZIP):
        out.extend(chunk_res.unwrap())
    assert bytes(out) == raw
    assert (await store.delete(uri)).unwrap() is True
    assert (await store.exists(uri)).unwrap() is False


@pytest.mark.unit
async def test_obstore_returns_typed_errors_for_missing_objects() -> None:
    store = ObstoreObjectStorage.in_memory()
    assert (await store.exists("bronze/none.bin")).unwrap() is False
    assert (await store.get_bytes("bronze/none.bin")).unwrap_err().code == "OBJECT_NOT_FOUND"
    assert (
        await store.get_byte_range("bronze/none.bin", offset=0, length=4)
    ).unwrap_err().code == "OBJECT_NOT_FOUND"
    assert (
        await store.get_byte_range("bronze/none.bin", offset=0, length=0)
    ).unwrap_err().code == "OBJECT_NOT_FOUND"
    assert (
        await store.get_byte_range("bronze/none.bin", offset=-1, length=4)
    ).unwrap_err().code == "INVALID_BYTE_RANGE"
    assert (await store.open_read_stream("bronze/none.bin")).unwrap_err().code == "OBJECT_NOT_FOUND"
    assert (await store.delete("bronze/none.bin")).unwrap() is False
    assert (await store.iter_keys("bronze")).unwrap() == ()
