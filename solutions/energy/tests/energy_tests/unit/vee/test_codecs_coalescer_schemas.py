"""Unit tests for pure AMI streaming codecs, micro-batch coalescer, Arrow schemas, and parser registry."""

from __future__ import annotations

import asyncio
import gzip
from collections.abc import AsyncIterator, Iterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import BinaryIO

import pyarrow as pa
import pytest

from energy.entities.models import (
    HesVendor,
    MeterAssetVeeSnapshot,
)
from energy.logic.vee.coalescer import MicroBatchCoalescer
from energy.logic.vee.ports import BatchIngestContext
from energy.logic.vee.registry import VendorParserRegistry
from energy.logic.vee.schemas import (
    METER_ASSET_SNAPSHOT_SCHEMA,
    arrow_ipc_stream_to_table,
    meter_assets_to_arrow_table,
    parquet_bytes_to_table,
    table_to_arrow_ipc_stream,
    table_to_parquet_bytes,
)
from seedwork import DomainError, Result
from storage import CompressionCodec
from storage.codecs import StorageCodec


class _ControlledFlusher:
    def __init__(
        self,
        *,
        fail_on_call: int | None = None,
        cancel_on_call: int | None = None,
        block_first_call: bool = False,
    ) -> None:
        self.batches: list[tuple[str, str, tuple[str, ...]]] = []
        self._fail_on_call = fail_on_call
        self._cancel_on_call = cancel_on_call
        self._block_first_call = block_first_call
        self._call_index = 0
        self.flush_started = asyncio.Event()
        self.allow_finish = asyncio.Event()

    async def flush_batch(
        self,
        *,
        stream_name: str,
        batch_id: str,
        records: Sequence[str],
    ) -> None:
        self._call_index += 1
        self.flush_started.set()
        if self._block_first_call and self._call_index == 1:
            await self.allow_finish.wait()
        if self._cancel_on_call == self._call_index:
            raise asyncio.CancelledError
        if self._fail_on_call == self._call_index:
            raise RuntimeError("transient sink error")
        self.batches.append((stream_name, batch_id, tuple(records)))


class _DummyVendorParser:
    def __init__(self, key: str, label: str = "v1") -> None:
        self._key = key
        self.label = label

    @property
    def vendor_key(self) -> str:
        return self._key

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]:
        _ = (stream, context, chunk_size)
        return Result.ok(iter(()))


@pytest.mark.unit
@pytest.mark.parametrize(
    "codec",
    [CompressionCodec.NONE, CompressionCodec.GZIP, CompressionCodec.ZSTD],
)
def test_storage_codec_roundtrip(codec: CompressionCodec) -> None:
    payload = b'{"meter":"MTR-100","kwh":12.345}\n' * 64
    encoded = StorageCodec.compress(payload, codec).unwrap()
    decoded = StorageCodec.decompress(encoded, codec).unwrap()
    assert decoded == payload


@pytest.mark.unit
def test_storage_codec_detects_uri_suffix() -> None:
    assert (
        StorageCodec.detect_from_uri("bronze/zonos/2026-10-31/b1.json.gz") is CompressionCodec.GZIP
    )
    assert (
        StorageCodec.detect_from_uri("bronze/zonos/2026-10-31/b1.json.zst") is CompressionCodec.ZSTD
    )
    assert StorageCodec.detect_from_uri("bronze/zonos/2026-10-31/b1.json") is CompressionCodec.NONE


@pytest.mark.unit
def test_storage_codec_blocks_gzip_size_bomb() -> None:
    bomb = StorageCodec.compress(b"A" * 20_000, CompressionCodec.GZIP).unwrap()
    res = StorageCodec.decompress(bomb, CompressionCodec.GZIP, max_decompressed_bytes=1024)
    assert res.is_err
    assert res.unwrap_err().code == "DECOMPRESSION_LIMIT_EXCEEDED"


@pytest.mark.unit
def test_storage_codec_blocks_zstd_ratio_bomb() -> None:
    bomb = StorageCodec.compress(b"0" * (2 * 1024 * 1024), CompressionCodec.ZSTD).unwrap()
    res = StorageCodec.decompress(
        bomb,
        CompressionCodec.ZSTD,
        max_decompressed_bytes=10 * 1024 * 1024,
        max_compression_ratio=50.0,
    )
    assert res.is_err
    assert res.unwrap_err().code == "DECOMPRESSION_BOMB_DETECTED"


@pytest.mark.unit
@pytest.mark.parametrize("codec", [CompressionCodec.GZIP, CompressionCodec.ZSTD])
async def test_storage_codec_aborts_streaming_zip_bomb_with_bounded_memory(
    codec: CompressionCodec,
) -> None:
    bomb = StorageCodec.compress(b"Z" * (4 * 1024 * 1024), codec).unwrap()

    async def _chunks() -> AsyncIterator[bytes]:
        yield bomb

    emitted = 0
    error_code: str | None = None
    async for res in StorageCodec.iter_decompress_stream(
        _chunks(),
        codec,
        max_output_bytes=128 * 1024,
        max_compression_ratio=1000.0,
    ):
        if res.is_err:
            error_code = res.unwrap_err().code
            break
        emitted += len(res.unwrap())

    assert error_code == "DECOMPRESSION_LIMIT_EXCEEDED"
    assert emitted <= 128 * 1024


@pytest.mark.unit
@pytest.mark.parametrize("codec", [CompressionCodec.GZIP, CompressionCodec.ZSTD])
async def test_storage_codec_rejects_truncated_stream(codec: CompressionCodec) -> None:
    encoded = StorageCodec.compress(b"telemetry-row-payload\n" * 200, codec).unwrap()
    truncated = encoded[:-8]

    async def _chunks() -> AsyncIterator[bytes]:
        yield truncated

    error_code: str | None = None
    async for res in StorageCodec.iter_decompress_stream(_chunks(), codec):
        if res.is_err:
            error_code = res.unwrap_err().code
            break
    assert error_code == "DECOMPRESSION_FAILED"


@pytest.mark.unit
def test_storage_codec_decodes_multi_member_gzip() -> None:
    multi = gzip.compress(b"member-one\n") + gzip.compress(b"member-two\n")
    decoded = StorageCodec.decompress(multi, CompressionCodec.GZIP).unwrap()
    assert decoded == b"member-one\nmember-two\n"


@pytest.mark.unit
def test_storage_codec_decodes_multi_frame_zstd() -> None:
    f1 = StorageCodec.compress(b"frame-one\n", CompressionCodec.ZSTD).unwrap()
    f2 = StorageCodec.compress(b"frame-two\n", CompressionCodec.ZSTD).unwrap()
    decoded = StorageCodec.decompress(f1 + f2, CompressionCodec.ZSTD).unwrap()
    assert decoded == b"frame-one\nframe-two\n"


@pytest.mark.unit
@pytest.mark.parametrize("codec", [CompressionCodec.GZIP, CompressionCodec.ZSTD])
async def test_storage_codec_incremental_stream_roundtrip(codec: CompressionCodec) -> None:
    async def _gen() -> AsyncIterator[bytes]:
        yield b"chunk-1-" * 500
        yield b"chunk-2-" * 500

    compressed_chunks = [c async for c in StorageCodec.iter_compress_stream(_gen(), codec)]
    assert len(compressed_chunks) >= 1

    async def _comp_gen() -> AsyncIterator[bytes]:
        for c in compressed_chunks:
            yield c

    out = bytearray()
    async for res in StorageCodec.iter_decompress_stream(_comp_gen(), codec):
        out.extend(res.unwrap())
    assert bytes(out) == (b"chunk-1-" * 500) + (b"chunk-2-" * 500)


@pytest.mark.unit
def test_storage_codec_rejects_invalid_decompression_limits() -> None:
    res = StorageCodec.decompress(b"abc", CompressionCodec.NONE, max_decompressed_bytes=0)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_DECOMPRESSION_LIMIT"


@pytest.mark.unit
async def test_coalescer_releases_lock_during_blocked_flush() -> None:
    flusher = _ControlledFlusher(block_first_call=True)
    coalescer: MicroBatchCoalescer[str] = MicroBatchCoalescer(
        stream_name="zonos_intervals",
        flusher=flusher,
        batch_size_threshold=2,
        max_window_seconds=60.0,
    )
    assert await coalescer.push("r1") is False

    flush_task = asyncio.create_task(coalescer.push("r2"))
    await flusher.flush_started.wait()

    # Concurrent push MUST NOT block while network flush holds no lock
    assert await asyncio.wait_for(coalescer.push("r3_during_flush"), timeout=1.0) is False
    flusher.allow_finish.set()
    assert await flush_task is True
    assert coalescer.current_buffer_size == 1


@pytest.mark.unit
async def test_coalescer_chunks_push_many_at_threshold() -> None:
    flusher = _ControlledFlusher()
    coalescer: MicroBatchCoalescer[str] = MicroBatchCoalescer(
        stream_name="landis_intervals",
        flusher=flusher,
        batch_size_threshold=2,
    )
    assert await coalescer.push_many(["a", "b", "c", "d", "e"]) is True
    assert len(flusher.batches) == 2
    assert flusher.batches[0][2] == ("a", "b")
    assert flusher.batches[1][2] == ("c", "d")
    assert coalescer.current_buffer_size == 1


@pytest.mark.unit
async def test_coalescer_restores_all_unflushed_chunks_on_second_chunk_failure() -> None:
    flusher = _ControlledFlusher(fail_on_call=2)
    coalescer: MicroBatchCoalescer[str] = MicroBatchCoalescer(
        stream_name="itron_intervals",
        flusher=flusher,
        batch_size_threshold=2,
    )
    with pytest.raises(RuntimeError, match="transient sink error"):
        await coalescer.push_many(["a", "b", "c", "d", "e", "f"])

    # Chunk 1 ("a", "b") succeeded; chunks 2 ("c", "d") and 3 ("e", "f") MUST both be restored!
    assert len(flusher.batches) == 1
    assert flusher.batches[0][2] == ("a", "b")
    assert coalescer.current_buffer_size == 4
    assert await coalescer.flush_all() == 4
    assert flusher.batches[1][2] == ("c", "d")
    assert flusher.batches[2][2] == ("e", "f")


@pytest.mark.unit
async def test_coalescer_restores_buffer_on_task_cancellation() -> None:
    flusher = _ControlledFlusher(cancel_on_call=1)
    coalescer: MicroBatchCoalescer[str] = MicroBatchCoalescer(
        stream_name="zonos_cancel",
        flusher=flusher,
        batch_size_threshold=2,
    )
    with pytest.raises(asyncio.CancelledError):
        await coalescer.push_many(["x", "y"])

    assert coalescer.current_buffer_size == 2


@pytest.mark.unit
def test_coalescer_rejects_non_finite_window() -> None:
    with pytest.raises(ValueError, match="max_window_seconds"):
        MicroBatchCoalescer(
            stream_name="bad",
            flusher=_ControlledFlusher(),
            max_window_seconds=float("nan"),
        )


@pytest.mark.unit
def test_arrow_ipc_bomb_guard_rejects_oversized_decoded_table() -> None:
    tbl = pa.table({"x": ["A" * 1024 for _ in range(100)]})
    ipc_bytes = table_to_arrow_ipc_stream(tbl)
    res = arrow_ipc_stream_to_table(ipc_bytes, max_uncompressed_bytes=4096)
    assert res.is_err
    assert res.unwrap_err().code == "ARROW_IPC_BOMB_DETECTED"


@pytest.mark.unit
def test_parquet_bomb_guard_rejects_oversized_uncompressed_row_groups() -> None:
    tbl = pa.table({"x": ["B" * 1024 for _ in range(100)]})
    pq_bytes = table_to_parquet_bytes(tbl)
    res = parquet_bytes_to_table(pq_bytes, max_uncompressed_bytes=4096)
    assert res.is_err
    assert res.unwrap_err().code == "PARQUET_BOMB_DETECTED"


@pytest.mark.unit
def test_meter_asset_snapshot_schema_uses_decimal128_18_6_multiplier() -> None:
    field = METER_ASSET_SNAPSHOT_SCHEMA.field("multiplier")
    assert field.type == pa.decimal128(18, 6)
    asset = MeterAssetVeeSnapshot(
        meter_serial="MTR-MULT",
        effective_from_utc=datetime(2026, 1, 1, tzinfo=UTC),
        effective_to_utc=None,
        iana_timezone="UTC",
        multiplier=Decimal("123456789012.123456"),
        register_digits=5,
        is_solar_bidirectional=False,
    )
    table = meter_assets_to_arrow_table([asset])
    assert table.to_pylist()[0]["multiplier"] == Decimal("123456789012.123456")


@pytest.mark.unit
def test_vendor_parser_registry_enforces_explicit_replace_method() -> None:
    p1 = _DummyVendorParser(HesVendor.SENSUS.value, label="v1")
    p2 = _DummyVendorParser(HesVendor.SENSUS.value, label="v2")
    registry = VendorParserRegistry((p1,))

    assert registry.resolve(HesVendor.SENSUS).unwrap() is p1
    dup = registry.register(p2)
    assert dup.is_err
    assert dup.unwrap_err().code == "DUPLICATE_VENDOR_KEY"

    registry.register_or_replace(p2).unwrap()
    assert registry.resolve(HesVendor.SENSUS).unwrap() is p2
    assert registry.resolve("unknown_hes").unwrap_err().code == "UNSUPPORTED_HES_VENDOR"
