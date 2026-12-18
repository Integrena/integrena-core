"""Pure hexagonal object storage ports, Claim-Check envelopes, and CWE-22-safe key builder."""

from __future__ import annotations

import math
import re
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Protocol

from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError, is_valid_sha256

_SAFE_KEY_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")

# 4 GiB default ceiling for streaming archives (500 MB - 2 GB SFTP files)
DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES = 4 * 1024 * 1024 * 1024
# 256 MiB ceiling for in-memory one-shot decompress()
DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES = 256 * 1024 * 1024
# Reject decompression bombs expanding > 100x once output exceeds 1 MiB
DEFAULT_MAX_COMPRESSION_RATIO = 100.0


@dataclass(frozen=True, kw_only=True)
class ObjectNotFoundError(NotFoundError):
    """Returned when a requested object key/URI does not exist in object storage."""

    code: str = "OBJECT_NOT_FOUND"
    object_uri: str = ""


class CompressionCodec(StrEnum):
    """Supported payload compression codecs for object storage layers."""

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
    """Medallion & operational object storage layers inside a deployment cell."""

    BRONZE = "bronze"
    SILVER = "silver"
    QUARANTINE = "quarantine"
    CLAIM_CHECK = "claim-check"
    AUDIT = "audit"


@dataclass(frozen=True)
class DecompressionLimits:
    """Configurable byte and compression-ratio safety bounds for streaming decompression."""

    max_output_bytes: int = DEFAULT_MAX_STREAM_DECOMPRESSED_BYTES
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO

    def __post_init__(self) -> None:
        if self.max_output_bytes <= 0:
            raise ValueError("max_output_bytes must be > 0")
        if not math.isfinite(self.max_compression_ratio) or self.max_compression_ratio < 0.0:
            raise ValueError("max_compression_ratio must be finite and >= 0.0")


class ClaimCheckMode(StrEnum):
    """Transport payload mode chosen by ClaimCheckRouter."""

    INLINE = "INLINE"
    OBJECT_STORAGE_CLAIM_CHECK = "OBJECT_STORAGE_CLAIM_CHECK"


@dataclass(frozen=True)
class ClaimCheckEnvelope:
    """Routed payload envelope carrying either inline bytes or a verified Object Storage URI."""

    mode: ClaimCheckMode
    payload_sha256: str
    payload_bytes_length: int
    inline_bytes: bytes | None = None
    claim_check_uri: str | None = None
    content_type: str = "application/json"
    metadata: JsonDict = field(default_factory=dict)

    def __post_init__(self) -> None:
        normalized_sha = self.payload_sha256.strip().lower()
        if not is_valid_sha256(normalized_sha):
            raise ValueError("payload_sha256 must be a 64-character hex SHA-256 digest")
        object.__setattr__(self, "payload_sha256", normalized_sha)
        if isinstance(self.payload_bytes_length, bool) or self.payload_bytes_length < 0:
            raise ValueError("payload_bytes_length must be >= 0")
        if self.mode is ClaimCheckMode.INLINE:
            if self.inline_bytes is None:
                raise ValueError("INLINE ClaimCheckEnvelope requires inline_bytes")
            if self.claim_check_uri is not None:
                raise ValueError("INLINE ClaimCheckEnvelope must not set claim_check_uri")
        else:
            if not self.claim_check_uri or not self.claim_check_uri.strip():
                raise ValueError(
                    "OBJECT_STORAGE_CLAIM_CHECK ClaimCheckEnvelope requires claim_check_uri"
                )
            if self.inline_bytes is not None:
                raise ValueError(
                    "OBJECT_STORAGE_CLAIM_CHECK ClaimCheckEnvelope must not set inline_bytes"
                )


class ClaimCheckPort(Protocol):
    """Hexagonal Claim-Check routing port for spilling oversized payloads to object storage."""

    @property
    def threshold_bytes(self) -> int: ...

    async def route(
        self,
        *,
        stream_name: str,
        payload_bytes: bytes,
        extension: str = "json",
        content_type: str = "application/json",
        batch_id: str | None = None,
        metadata: JsonDict | None = None,
        partition_date_utc: datetime | None = None,
    ) -> Result[ClaimCheckEnvelope, DomainError]: ...

    async def resolve_payload(self, envelope: ClaimCheckEnvelope) -> Result[bytes, DomainError]: ...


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
