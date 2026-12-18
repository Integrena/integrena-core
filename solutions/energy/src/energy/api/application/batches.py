"""Application use cases for AMI Batch Manifests and Codec-Aware Bronze Raw Snippets."""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from datetime import datetime

import structlog

from energy.api.ports import EnergyOpsStorePort
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
)
from http_api import OpsPage
from seedwork import (
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)
from storage import CompressionCodec, ObjectStoragePort
from storage.codecs import StorageCodec

logger = structlog.get_logger(__name__)

MAX_RAW_SNIPPET_BYTES = 65_536  # 64 KiB cap for instant Byte-Range GET / decompressed preview
MAX_COMPRESSED_SNIPPET_SCAN_BYTES = 64 * 1024 * 1024  # 64 MiB decompressed seek cap
_DECOMPRESS_CHUNK_HEADROOM_BYTES = 65_536


@dataclass(frozen=True)
class ListBatchesQuery:
    """Co-located CQRS query DTO for paginated AMI Batch Manifest listing."""

    status: BatchStatus | None = None
    hes_vendor: str | None = None
    correlation_id: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    limit: int = 50
    offset: int = 0


class ListBatchesUseCase:
    """Lists paginated AMI Batch Manifests through EnergyOpsStorePort."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(self, query: ListBatchesQuery) -> OpsPage[BatchManifest]:
        return await self._ops_store.list_batches(
            status=query.status,
            hes_vendor=query.hes_vendor,
            correlation_id=query.correlation_id,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )


@dataclass(frozen=True)
class GetRawSnippetQuery:
    """Co-located query DTO for Bronze S3 / RustFS Byte-Range GET inspection."""

    batch_id: str
    offset: int = 0
    length: int = 4096


@dataclass(frozen=True)
class RawSnippetDto:
    """Decoded Bronze raw byte-range preview returned to the Operations Cockpit."""

    batch_id: str
    bronze_uri: str
    bronze_sha256: str
    offset: int
    bytes_returned: int
    content_utf8: str


class GetRawSnippetUseCase:
    """Fetches a bounded Bronze raw payload byte-range (O(1) range GET or codec-aware decompression)."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        object_storage: ObjectStoragePort | None,
    ) -> None:
        self._ops_store = ops_store
        self._object_storage = object_storage

    async def _read_compressed_slice(
        self,
        *,
        object_storage: ObjectStoragePort,
        bronze_uri: str,
        codec: CompressionCodec,
        offset: int,
        length: int,
    ) -> Result[bytes, DomainError]:
        end_byte = offset + length
        if end_byte > MAX_COMPRESSED_SNIPPET_SCAN_BYTES:
            return Result.fail(
                ValidationError(
                    code="INVALID_BYTE_RANGE",
                    message=(
                        f"Compressed Bronze offset+length ({end_byte}) exceeds safety scan ceiling "
                        f"({MAX_COMPRESSED_SNIPPET_SCAN_BYTES} bytes)."
                    ),
                    remediation_hint="Request an offset within the first 64 MiB of a compressed Bronze file.",
                )
            )
        collected = bytearray()
        cursor = 0
        stream_res = await object_storage.open_read_stream(bronze_uri)
        if stream_res.is_err:
            return Result.fail(stream_res.unwrap_err())
        raw_stream = stream_res.unwrap()
        decompressed = StorageCodec.iter_decompress_stream(
            raw_stream,
            codec,
            max_output_bytes=max(end_byte + _DECOMPRESS_CHUNK_HEADROOM_BYTES, 1024 * 1024),
        )
        async with contextlib.aclosing(decompressed) as stream:
            async for chunk_res in stream:
                if chunk_res.is_err:
                    err = chunk_res.unwrap_err()
                    if isinstance(err, TransientError):
                        return Result.fail(err)
                    return Result.fail(
                        UpstreamFailureError(
                            code=err.code,
                            message=err.message,
                            remediation_hint=err.remediation_hint,
                        )
                    )
                piece = chunk_res.unwrap()
                piece_end = cursor + len(piece)
                if piece_end > offset and cursor < end_byte:
                    start_in_piece = max(0, offset - cursor)
                    end_in_piece = min(len(piece), end_byte - cursor)
                    collected.extend(piece[start_in_piece:end_in_piece])
                cursor = piece_end
                if cursor >= end_byte:
                    break
        return Result.ok(bytes(collected))

    async def execute(self, query: GetRawSnippetQuery) -> Result[RawSnippetDto, DomainError]:
        if isinstance(query.offset, bool) or query.offset < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BYTE_RANGE",
                    message="offset must be a non-negative integer.",
                    remediation_hint="Pass offset >= 0.",
                )
            )
        if (
            isinstance(query.length, bool)
            or query.length <= 0
            or query.length > MAX_RAW_SNIPPET_BYTES
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BYTE_RANGE",
                    message=f"length must be between 1 and {MAX_RAW_SNIPPET_BYTES} bytes.",
                    remediation_hint=f"Request at most {MAX_RAW_SNIPPET_BYTES} bytes per snippet.",
                )
            )
        if self._object_storage is None:
            return Result.fail(
                TransientError(
                    code="OBJECT_STORAGE_UNAVAILABLE",
                    message="Object storage adapter is not configured on EnergyApiState.",
                    remediation_hint="Wire S3 / RustFS / Local ObjectStoragePort at startup.",
                )
            )
        batch = await self._ops_store.get_batch_by_id(query.batch_id)
        if batch is None:
            return Result.fail(
                NotFoundError(
                    code="BATCH_MANIFEST_NOT_FOUND",
                    message=f"Batch '{query.batch_id}' was not found.",
                    remediation_hint="Verify batch_id from GET /api/v1/batches.",
                )
            )

        codec = StorageCodec.detect_from_uri(batch.bronze_uri)
        if codec is CompressionCodec.NONE:
            range_res = await self._object_storage.get_byte_range(
                batch.bronze_uri,
                offset=query.offset,
                length=query.length,
            )
        else:
            range_res = await self._read_compressed_slice(
                object_storage=self._object_storage,
                bronze_uri=batch.bronze_uri,
                codec=codec,
                offset=query.offset,
                length=query.length,
            )
        if range_res.is_err:
            err = range_res.unwrap_err()
            logger.error(
                "bronze_raw_snippet_failed",
                batch_id=batch.id,
                codec=codec.value,
                error_code=err.code,
            )
            return Result.fail(err)
        raw_bytes = range_res.unwrap()
        return Result.ok(
            RawSnippetDto(
                batch_id=batch.id,
                bronze_uri=batch.bronze_uri,
                bronze_sha256=batch.bronze_sha256,
                offset=query.offset,
                bytes_returned=len(raw_bytes),
                content_utf8=raw_bytes.decode("utf-8", errors="replace"),
            )
        )
