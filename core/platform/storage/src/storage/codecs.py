"""Incremental PyArrow-native streaming compression/decompression codecs with zip-bomb guards."""

from __future__ import annotations

import asyncio
import contextlib
import io
import math
import re
import threading
import zlib
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Buffer
from typing import Literal

import pyarrow as pa

from seedwork import DomainError, PayloadTooLargeError, Result, TransientError, ValidationError
from storage.ports import (
    DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES,
    DEFAULT_MAX_COMPRESSION_RATIO,
    DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES,
    CompressionCodec,
)

_RATIO_CHECK_MIN_OUTPUT_BYTES = 1024 * 1024
_STREAM_READ_CHUNK_BYTES = 65_536
_BRIDGE_MAX_PENDING_CHUNKS = 4
_SENSITIVE_TEXT_RE = re.compile(
    r"(://[^/@\s]+@|Bearer\s+[A-Za-z0-9._~+/-]+=*)",
    re.IGNORECASE,
)


def _redact_codec_error(detail: str) -> str:
    return _SENSITIVE_TEXT_RE.sub("[REDACTED]", detail)[:512]


_ArrowCompression = Literal["gzip", "zstd"]


class _ChunkCollectingSink(io.BufferedIOBase):
    """Writable sink collecting compressed bytes emitted incrementally by PyArrow."""

    def __init__(self) -> None:
        self._chunks: list[bytes] = []

    def writable(self) -> bool:
        return True

    def write(self, buffer: Buffer) -> int:
        data = bytes(buffer)
        if data:
            self._chunks.append(data)
        return len(data)

    def drain(self) -> list[bytes]:
        if not self._chunks:
            return []
        drained = self._chunks
        self._chunks = []
        return drained


class _AsyncChunkBridgeReader(io.BufferedIOBase):
    """Backpressured bridge feeding async byte chunks into a blocking PyArrow reader thread."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._cond = threading.Condition()
        self._queue: deque[bytes] = deque()
        self._current = bytearray()
        self._eof = False
        self._closed = False
        self._bytes_read = 0
        self._space_available = asyncio.Event()
        self._space_available.set()
        self._upstream_error: BaseException | None = None

    @property
    def bytes_read(self) -> int:
        with self._cond:
            return self._bytes_read

    @property
    def upstream_error(self) -> BaseException | None:
        with self._cond:
            return self._upstream_error

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return False

    def writable(self) -> bool:
        return False

    async def push(self, chunk: bytes) -> bool:
        """Push one chunk from the event loop with bounded backpressure; returns False if closed."""
        while True:
            with self._cond:
                if self._closed:
                    return False
                if len(self._queue) < _BRIDGE_MAX_PENDING_CHUNKS:
                    self._queue.append(chunk)
                    self._cond.notify_all()
                    return True
                self._space_available.clear()
            await self._space_available.wait()

    def mark_eof(self) -> None:
        with self._cond:
            self._eof = True
            self._cond.notify_all()

    def mark_error(self, exc: BaseException) -> None:
        with self._cond:
            self._upstream_error = exc
            self._eof = True
            self._cond.notify_all()

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._queue.clear()
            self._cond.notify_all()
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._space_available.set)
        super().close()

    def read(self, size: int | None = -1) -> bytes:
        target = _STREAM_READ_CHUNK_BYTES if size is None or size < 0 else size
        if target == 0:
            return b""
        with self._cond:
            while not self._current and not self._queue and not self._eof and not self._closed:
                self._cond.wait()
            if self._closed:
                return b""
            if not self._current and self._queue:
                nxt = self._queue.popleft()
                self._bytes_read += len(nxt)
                self._current.extend(nxt)
                if len(self._queue) < _BRIDGE_MAX_PENDING_CHUNKS:
                    with contextlib.suppress(RuntimeError):
                        self._loop.call_soon_threadsafe(self._space_available.set)
            if not self._current:
                return b""
            take = min(target, len(self._current))
            out = bytes(self._current[:take])
            del self._current[:take]
            return out


class StorageCodec:
    """Streaming and bounded-buffer compression utilities backed natively by PyArrow C++ codecs."""

    @staticmethod
    def detect_from_uri(uri: str) -> CompressionCodec:
        """Infer compression codec from the object URI suffix."""
        lower = uri.lower()
        if lower.endswith(CompressionCodec.ZSTD.file_extension):
            return CompressionCodec.ZSTD
        if lower.endswith(CompressionCodec.GZIP.file_extension):
            return CompressionCodec.GZIP
        return CompressionCodec.NONE

    @staticmethod
    def _validate_limits(
        *,
        max_output_bytes: int,
        max_compression_ratio: float,
    ) -> DomainError | None:
        if max_output_bytes <= 0:
            return ValidationError(
                code="INVALID_DECOMPRESSION_LIMIT",
                message="max_output_bytes must be positive.",
                remediation_hint="Configure a positive byte limit for decompression.",
            )
        if not math.isfinite(max_compression_ratio) or max_compression_ratio < 0.0:
            return ValidationError(
                code="INVALID_DECOMPRESSION_LIMIT",
                message="max_compression_ratio must be finite and non-negative.",
                remediation_hint="Configure a finite non-negative compression ratio ceiling.",
            )
        return None

    @staticmethod
    def _to_arrow_compression(codec: CompressionCodec) -> _ArrowCompression | None:
        if codec is CompressionCodec.GZIP:
            return "gzip"
        if codec is CompressionCodec.ZSTD:
            return "zstd"
        return None

    @staticmethod
    def compress(data: bytes, codec: CompressionCodec) -> Result[bytes, DomainError]:
        """Compress an in-memory byte buffer using PyArrow's native C++ gzip/zstd codecs."""
        if codec is CompressionCodec.NONE:
            return Result.ok(data)
        arrow_comp = StorageCodec._to_arrow_compression(codec)
        if arrow_comp is None:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_COMPRESSION_CODEC",
                    message=f"Unsupported compression codec: {codec}",
                    remediation_hint="Use NONE, GZIP, or ZSTD.",
                )
            )
        try:
            sink = pa.BufferOutputStream()
            with pa.CompressedOutputStream(sink, arrow_comp) as writer:
                if data:
                    writer.write(data)
            return Result.ok(bytes(sink.getvalue().to_pybytes()))
        except (OSError, pa.ArrowException) as exc:
            return Result.fail(
                ValidationError(
                    code="COMPRESSION_FAILED",
                    message=f"{arrow_comp} compression failed: {_redact_codec_error(str(exc))}",
                    remediation_hint="Verify payload buffer integrity before compressing.",
                )
            )

    @staticmethod
    def decompress(
        data: bytes,
        codec: CompressionCodec,
        *,
        max_decompressed_bytes: int = DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES,
        max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    ) -> Result[bytes, DomainError]:
        """Decompress an in-memory buffer with strict output size, ratio, and truncation guards."""
        limit_err = StorageCodec._validate_limits(
            max_output_bytes=max_decompressed_bytes,
            max_compression_ratio=max_compression_ratio,
        )
        if limit_err is not None:
            return Result.fail(limit_err)
        if codec is CompressionCodec.NONE:
            if len(data) > max_decompressed_bytes:
                return Result.fail(
                    PayloadTooLargeError(
                        code="DECOMPRESSION_LIMIT_EXCEEDED",
                        message=(
                            f"Payload size {len(data)} exceeds limit "
                            f"{max_decompressed_bytes} bytes."
                        ),
                        remediation_hint="Use streaming ingestion for payloads above buffer limit.",
                    )
                )
            return Result.ok(data)
        arrow_comp = StorageCodec._to_arrow_compression(codec)
        if arrow_comp is None:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_COMPRESSION_CODEC",
                    message=f"Unsupported compression codec: {codec}",
                    remediation_hint="Use NONE, GZIP, or ZSTD.",
                )
            )
        return StorageCodec._decompress_arrow_buffer(
            data,
            compression=arrow_comp,
            label="Gzip" if arrow_comp == "gzip" else "Zstandard",
            max_decompressed_bytes=max_decompressed_bytes,
            max_compression_ratio=max_compression_ratio,
        )

    @staticmethod
    def _check_bomb_limits(
        *,
        compressed_bytes: int,
        output_bytes: int,
        max_output_bytes: int,
        max_compression_ratio: float,
    ) -> DomainError | None:
        if output_bytes > max_output_bytes:
            return PayloadTooLargeError(
                code="DECOMPRESSION_LIMIT_EXCEEDED",
                message=f"Decompressed payload exceeds limit ({max_output_bytes} bytes).",
                remediation_hint="Inspect Bronze archive for decompression bomb or raise stream limit.",
            )
        if (
            max_compression_ratio > 0.0
            and output_bytes >= _RATIO_CHECK_MIN_OUTPUT_BYTES
            and compressed_bytes > 0
            and (output_bytes / compressed_bytes) > max_compression_ratio
        ):
            return PayloadTooLargeError(
                code="DECOMPRESSION_BOMB_DETECTED",
                message=(
                    f"Decompression ratio {output_bytes / compressed_bytes:.1f}x exceeds "
                    f"safety ceiling {max_compression_ratio:.1f}x."
                ),
                remediation_hint="Quarantine suspected zip-bomb payload and alert security operations.",
            )
        return None

    @staticmethod
    def _decompress_arrow_buffer(
        data: bytes,
        *,
        compression: _ArrowCompression,
        label: str,
        max_decompressed_bytes: int,
        max_compression_ratio: float,
    ) -> Result[bytes, DomainError]:
        chunks: list[bytes] = []
        total = 0
        try:
            with pa.CompressedInputStream(pa.BufferReader(data), compression) as reader:
                while True:
                    piece = reader.read(_STREAM_READ_CHUNK_BYTES)
                    if not piece:
                        break
                    total += len(piece)
                    err = StorageCodec._check_bomb_limits(
                        compressed_bytes=len(data),
                        output_bytes=total,
                        max_output_bytes=max_decompressed_bytes,
                        max_compression_ratio=max_compression_ratio,
                    )
                    if err is not None:
                        return Result.fail(err)
                    chunks.append(piece)
        except (OSError, pa.ArrowException, zlib.error) as exc:
            return Result.fail(
                ValidationError(
                    code="DECOMPRESSION_FAILED",
                    message=f"{label} decompression failed: {_redact_codec_error(str(exc))}",
                    remediation_hint=f"Verify Bronze {compression} archive integrity and completeness.",
                )
            )
        return Result.ok(b"".join(chunks))

    @staticmethod
    async def iter_compress_stream(
        stream: AsyncIterable[bytes],
        codec: CompressionCodec,
    ) -> AsyncIterator[bytes]:
        """Incrementally compress an async byte stream off the event loop with bounded RAM."""
        if codec is CompressionCodec.NONE:
            async for chunk in stream:
                if chunk:
                    yield chunk
            return

        arrow_comp = StorageCodec._to_arrow_compression(codec)
        if arrow_comp is None:
            raise ValueError(f"Unsupported compression codec: {codec}")

        sink = _ChunkCollectingSink()
        writer = await asyncio.to_thread(
            pa.CompressedOutputStream,
            pa.PythonFile(sink, mode="w"),
            arrow_comp,
        )

        def _write_and_drain(data: bytes) -> list[bytes]:
            writer.write(data)
            writer.flush()
            return sink.drain()

        def _close_and_drain() -> list[bytes]:
            writer.close()
            return sink.drain()

        closed = False
        try:
            async for chunk in stream:
                if not chunk:
                    continue
                for piece in await asyncio.to_thread(_write_and_drain, chunk):
                    yield piece
            tail_pieces = await asyncio.to_thread(_close_and_drain)
            closed = True
            for piece in tail_pieces:
                yield piece
        finally:
            if not closed:
                with contextlib.suppress(OSError, pa.ArrowException):
                    await asyncio.to_thread(writer.close)

    @staticmethod
    async def iter_decompress_stream(
        stream: AsyncIterable[bytes],
        codec: CompressionCodec,
        *,
        max_output_bytes: int = DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES,
        max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    ) -> AsyncGenerator[Result[bytes, DomainError]]:
        """Incrementally decompress an async byte stream off the event loop with strict bomb & EOF guards.

        Handles multi-member GZIP and multi-frame ZSTD archives, aborts decompression bombs inside
        each 64 KiB read window (zero unbounded RAM allocation), and fails loudly on truncated EOF.
        """
        limit_err = StorageCodec._validate_limits(
            max_output_bytes=max_output_bytes,
            max_compression_ratio=max_compression_ratio,
        )
        if limit_err is not None:
            yield Result.fail(limit_err)
            return

        if codec is CompressionCodec.NONE:
            total_out = 0
            try:
                async for chunk in stream:
                    if not chunk:
                        continue
                    total_out += len(chunk)
                    if total_out > max_output_bytes:
                        yield Result.fail(
                            PayloadTooLargeError(
                                code="DECOMPRESSION_LIMIT_EXCEEDED",
                                message=f"Stream payload exceeds limit ({max_output_bytes} bytes).",
                                remediation_hint="Raise max_output_bytes or split the Bronze batch.",
                            )
                        )
                        return
                    yield Result.ok(chunk)
            except (OSError, RuntimeError) as exc:
                yield Result.fail(
                    TransientError(
                        code="STORAGE_IO_ERROR",
                        message=f"Upstream stream read failed: {_redact_codec_error(str(exc))}",
                        remediation_hint="Inspect Bronze object storage stream health and retry.",
                    )
                )
            return

        compression_name = StorageCodec._to_arrow_compression(codec)
        if compression_name is None:
            yield Result.fail(
                ValidationError(
                    code="UNSUPPORTED_COMPRESSION_CODEC",
                    message=f"Unsupported compression codec: {codec}",
                    remediation_hint="Use NONE, GZIP, or ZSTD.",
                )
            )
            return

        loop = asyncio.get_running_loop()
        bridge = _AsyncChunkBridgeReader(loop)

        async def _pump_upstream() -> None:
            try:
                async for chunk in stream:
                    if not chunk:
                        continue
                    accepted = await bridge.push(chunk)
                    if not accepted:
                        break
            except (OSError, RuntimeError, ValueError) as exc:
                bridge.mark_error(exc)
            finally:
                bridge.mark_eof()

        producer_task = asyncio.create_task(_pump_upstream())
        compressed_stream: pa.CompressedInputStream | None = None
        read_task: asyncio.Task[bytes] | None = None
        total_out = 0
        terminal_error: DomainError | None = None
        cleaned_up = False

        async def _cleanup() -> None:
            nonlocal cleaned_up, read_task, compressed_stream
            if cleaned_up:
                return
            cleaned_up = True
            bridge.close()
            if not producer_task.done():
                producer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await producer_task
            if read_task is not None:
                with contextlib.suppress(
                    asyncio.CancelledError, OSError, pa.ArrowException, zlib.error
                ):
                    await read_task
                read_task = None
            if compressed_stream is not None:
                stream_to_close = compressed_stream
                compressed_stream = None
                with contextlib.suppress(OSError, pa.ArrowException):
                    await asyncio.to_thread(stream_to_close.close)

        try:
            reader = await asyncio.to_thread(
                pa.CompressedInputStream,
                pa.PythonFile(bridge, mode="r"),
                compression_name,
            )
            compressed_stream = reader
            while True:
                read_task = asyncio.create_task(
                    asyncio.to_thread(reader.read, _STREAM_READ_CHUNK_BYTES)
                )
                piece = await read_task
                read_task = None
                if not piece:
                    break
                total_out += len(piece)
                err = StorageCodec._check_bomb_limits(
                    compressed_bytes=bridge.bytes_read,
                    output_bytes=total_out,
                    max_output_bytes=max_output_bytes,
                    max_compression_ratio=max_compression_ratio,
                )
                if err is not None:
                    terminal_error = err
                    break
                yield Result.ok(piece)
            if terminal_error is None and bridge.upstream_error is not None:
                terminal_error = TransientError(
                    code="STORAGE_IO_ERROR",
                    message=(
                        f"Upstream stream error during {compression_name} decompression: "
                        f"{_redact_codec_error(str(bridge.upstream_error))}"
                    ),
                    remediation_hint="Inspect Bronze object storage stream health and retry.",
                )
        except (OSError, pa.ArrowException, zlib.error) as exc:
            if bridge.upstream_error is not None:
                terminal_error = TransientError(
                    code="STORAGE_IO_ERROR",
                    message=(
                        f"Upstream stream error during {compression_name} decompression: "
                        f"{_redact_codec_error(str(bridge.upstream_error))}"
                    ),
                    remediation_hint="Inspect Bronze object storage stream health and retry.",
                )
            else:
                terminal_error = ValidationError(
                    code="DECOMPRESSION_FAILED",
                    message=(
                        f"Streaming {compression_name} decompression failed: "
                        f"{_redact_codec_error(str(exc))}"
                    ),
                    remediation_hint=(
                        f"Verify Bronze {compression_name} archive integrity and completeness."
                    ),
                )
        finally:
            await _cleanup()
        if terminal_error is not None:
            yield Result.fail(terminal_error)
