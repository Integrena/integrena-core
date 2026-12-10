"""Pure hexagonal storage ports, value objects, and CWE-22-safe key builder (zero infra imports)."""

from __future__ import annotations

import math
import re
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol, TypeVar

from canonical import HesVendor, ProfileType
from seedwork import DomainError, NotFoundError, Result, ValidationError

_SAFE_KEY_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")

# 4 GiB default ceiling for streaming utility AMI drops (500 MB - 2 GB SFTP files)
DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES = 4 * 1024 * 1024 * 1024
# 256 MiB ceiling for in-memory one-shot decompress()
DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES = 256 * 1024 * 1024
# Reject decompression bombs expanding > 100x once output exceeds 1 MiB
DEFAULT_MAX_COMPRESSION_RATIO = 100.0

T_contra = TypeVar("T_contra", contravariant=True)


@dataclass(frozen=True, kw_only=True)
class ObjectNotFoundError(NotFoundError):
    """Returned when a requested object key/URI does not exist in object storage."""

    code: str = "OBJECT_NOT_FOUND"
    object_uri: str = ""


class CompressionCodec(StrEnum):
    """Supported payload compression codecs for Bronze/Silver object storage."""

    NONE = "NONE"
    GZIP = "GZIP"
    ZSTD = "ZSTD"

    @property
    def file_extension(self) -> str:
        extensions: dict[CompressionCodec, str] = {
            CompressionCodec.NONE: "",
            CompressionCodec.GZIP: ".gz",
            CompressionCodec.ZSTD: ".zst",
        }
        return extensions[self]


class StorageLayer(StrEnum):
    """Medallion & operational object storage layers inside a single-tenant Utility Cell."""

    BRONZE = "bronze"
    SILVER = "silver"
    QUARANTINE = "quarantine"
    CLAIM_CHECK = "claim-check"
    AUDIT = "audit"


@dataclass(frozen=True)
class DecompressionLimits:
    """Configurable byte and compression-ratio safety bounds for Bronze streaming decompression."""

    max_output_bytes: int = DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO

    def __post_init__(self) -> None:
        if self.max_output_bytes <= 0:
            raise ValueError("max_output_bytes must be > 0")
        if not math.isfinite(self.max_compression_ratio) or self.max_compression_ratio < 0.0:
            raise ValueError("max_compression_ratio must be finite and >= 0.0")


class BatchFlusherPort(Protocol[T_contra]):
    """Outbound port invoked whenever a MicroBatchCoalescer flushes a sealed micro-batch."""

    async def flush_batch(
        self,
        *,
        stream_name: str,
        batch_id: str,
        records: Sequence[T_contra],
    ) -> None: ...


@dataclass(frozen=True)
class CoalescerMetrics:
    """Point-in-time snapshot of an in-memory MicroBatchCoalescer."""

    stream_name: str
    buffered_count: int
    batch_size_threshold: int
    window_duration_seconds: float
    total_flushes: int
    total_records_flushed: int


@dataclass(frozen=True)
class BatchIngestContext:
    """Envelope metadata carried alongside raw streams for vendor parsers and Silver sinks."""

    batch_id: str
    hes_vendor: HesVendor | str
    hes_endpoint_key: str
    source_filename: str
    default_meter_serial: str | None = None
    default_profile_type: ProfileType = ProfileType.INTERVAL_LOAD
    correlation_id: str | None = None
    default_iana_timezone: str = "UTC"
    partition_date_utc: datetime | None = None
    original_batch_id: str | None = None


@dataclass(frozen=True)
class SilverCommitReceipt:
    """Immutable receipt returned by Iceberg, ClickHouse, Parquet, or Composite Silver sinks."""

    batch_id: str
    sink_name: str
    committed_rows: int
    snapshot_ref: str
    silver_uri: str | None = None


def _validate_key_segment(value: str, *, field_name: str) -> Result[str, DomainError]:
    cleaned = value.strip()
    if (
        not cleaned
        or cleaned == "."
        or ".." in cleaned
        or "/" in cleaned
        or "\\" in cleaned
        or "\x00" in cleaned
        or not _SAFE_KEY_SEGMENT_RE.match(cleaned)
    ):
        return Result.fail(
            ValidationError(
                code="PATH_TRAVERSAL_BLOCKED",
                message=f"Invalid storage key segment for '{field_name}': '{value}'.",
                remediation_hint=(
                    f"Provide an alphanumeric/dot/dash/underscore value for '{field_name}' "
                    "without path separators, '.', or '..'."
                ),
            )
        )
    return Result.ok(cleaned)


def build_partitioned_key(
    *,
    layer: StorageLayer,
    stream_name: str,
    batch_id: str,
    extension: str = "raw",
    compression: CompressionCodec = CompressionCodec.NONE,
    partition_date_utc: datetime | None = None,
) -> Result[str, DomainError]:
    """Build CWE-22-validated canonical key: {layer}/{stream_name}/{YYYY-MM-DD}/{batch_id}.{ext}."""
    stream_res = _validate_key_segment(stream_name, field_name="stream_name")
    if stream_res.is_err:
        return stream_res
    batch_res = _validate_key_segment(batch_id, field_name="batch_id")
    if batch_res.is_err:
        return batch_res
    ext_clean = extension.strip().lstrip(".")
    ext_res = _validate_key_segment(ext_clean, field_name="extension")
    if ext_res.is_err:
        return ext_res

    if partition_date_utc is not None and (
        partition_date_utc.tzinfo is None or partition_date_utc.utcoffset() is None
    ):
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message="partition_date_utc must be timezone-aware UTC.",
                remediation_hint="Pass an explicit timezone-aware UTC datetime for partition_date_utc.",
            )
        )

    date_str = (partition_date_utc or datetime.now(UTC)).astimezone(UTC).strftime("%Y-%m-%d")
    ext = ext_res.unwrap()
    if compression is not CompressionCodec.NONE:
        dot_ext = compression.file_extension
        bare_ext = dot_ext.lstrip(".")
        lower_ext = ext.lower()
        if lower_ext != bare_ext and not lower_ext.endswith(dot_ext):
            ext = f"{ext}{dot_ext}"
    return Result.ok(f"{layer.value}/{stream_res.unwrap()}/{date_str}/{batch_res.unwrap()}.{ext}")


class ObjectStoragePort(Protocol):
    """Async-first cloud-agnostic object store port returning Result[T, DomainError]."""

    async def get_bytes(self, uri: str) -> Result[bytes, DomainError]: ...

    async def get_byte_range(
        self, uri: str, *, offset: int, length: int
    ) -> Result[bytes, DomainError]: ...

    async def open_read_stream(self, uri: str) -> Result[AsyncIterator[bytes], DomainError]: ...

    async def put_bytes(
        self, uri: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> Result[str, DomainError]: ...

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        content_type: str = "application/octet-stream",
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]: ...

    async def delete(self, uri: str) -> Result[bool, DomainError]: ...

    async def exists(self, uri: str) -> Result[bool, DomainError]: ...

    async def iter_keys(
        self, prefix: str, *, limit: int = 10_000
    ) -> Result[tuple[str, ...], DomainError]: ...

    def build_partitioned_key(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        extension: str = "raw",
        compression: CompressionCodec = CompressionCodec.NONE,
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]: ...
