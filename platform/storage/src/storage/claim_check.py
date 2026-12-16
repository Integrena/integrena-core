"""Claim-Check payload router: <= 10 MiB inline vs > 10 MiB ZSTD-compressed Object Storage."""

from __future__ import annotations

import contextlib
import hashlib
import re
from datetime import UTC, datetime
from urllib.parse import unquote, urlparse

import structlog

from security import scrub_string_value
from seedwork import (
    DomainError,
    JsonDict,
    PayloadTooLargeError,
    Result,
    UpstreamFailureError,
    ValidationError,
    generate_id,
)
from storage.codecs import StorageCodec
from storage.ports import (
    DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES,
    ClaimCheckEnvelope,
    ClaimCheckMode,
    ClaimCheckPort,
    CompressionCodec,
    ObjectStoragePort,
    StorageLayer,
)

logger = structlog.get_logger(__name__)

DEFAULT_CLAIM_CHECK_THRESHOLD_BYTES = 10 * 1024 * 1024  # 10 MiB
_FORBIDDEN_OTHER_LAYERS: frozenset[str] = frozenset(
    layer.value for layer in StorageLayer if layer is not StorageLayer.CLAIM_CHECK
)
_ISO_DATE_SEGMENT_RE = re.compile(r"\A\d{4}-\d{2}-\d{2}\Z")


def _is_valid_claim_check_uri(uri: str) -> bool:
    """Strictly verify a URI resides in StorageLayer.CLAIM_CHECK without traversal or layer escape."""
    cleaned = uri.strip()
    if not cleaned or "\x00" in cleaned or "\\" in cleaned:
        return False
    if "://" in cleaned:
        parsed = urlparse(cleaned)
        if parsed.query or parsed.fragment:
            return False
        raw_path = unquote(parsed.path)
        if "\x00" in raw_path or "\\" in raw_path:
            return False
        segments = [seg for seg in raw_path.split("/") if seg]
    else:
        if cleaned.startswith("/"):
            return False
        segments = [seg for seg in cleaned.split("/") if seg]
    if not segments or any(seg in (".", "..") for seg in segments):
        return False
    if "://" not in cleaned:
        return segments[0] == StorageLayer.CLAIM_CHECK.value and len(segments) >= 2
    # Canonical partitioned URI: .../{claim-check}/{stream}/{YYYY-MM-DD}/{batch}.{ext}
    if len(segments) < 4 or segments[-4] != StorageLayer.CLAIM_CHECK.value:
        return False
    if not _ISO_DATE_SEGMENT_RE.fullmatch(segments[-2]):
        return False
    return not any(seg in _FORBIDDEN_OTHER_LAYERS for seg in segments[:-4])


class ClaimCheckRouter(ClaimCheckPort):
    """Routes outbound payloads <= threshold inline and spills > threshold to ``claim-check/`` storage."""

    def __init__(
        self,
        storage: ObjectStoragePort,
        *,
        threshold_bytes: int = DEFAULT_CLAIM_CHECK_THRESHOLD_BYTES,
        compression: CompressionCodec = CompressionCodec.ZSTD,
        max_resolve_bytes: int = DEFAULT_MAX_BUFFER_DECOMPRESSED_BYTES,
    ) -> None:
        if threshold_bytes <= 0:
            raise ValueError("threshold_bytes must be positive")
        if max_resolve_bytes <= 0:
            raise ValueError("max_resolve_bytes must be positive")
        self._storage = storage
        self._threshold_bytes = threshold_bytes
        self._compression = compression
        self._max_resolve_bytes = max_resolve_bytes

    @property
    def threshold_bytes(self) -> int:
        return self._threshold_bytes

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
    ) -> Result[ClaimCheckEnvelope, DomainError]:
        digest = hashlib.sha256(payload_bytes).hexdigest()
        size = len(payload_bytes)
        if size <= self._threshold_bytes:
            return Result.ok(
                ClaimCheckEnvelope(
                    mode=ClaimCheckMode.INLINE,
                    payload_sha256=digest,
                    payload_bytes_length=size,
                    inline_bytes=payload_bytes,
                    claim_check_uri=None,
                    content_type=content_type,
                    metadata=dict(metadata or {}),
                )
            )

        effective_id = batch_id or generate_id("ig_chk")
        put_res = await self._storage.put_partitioned(
            layer=StorageLayer.CLAIM_CHECK,
            stream_name=stream_name,
            batch_id=effective_id,
            data=payload_bytes,
            extension=extension,
            compression=self._compression,
            content_type=content_type,
            partition_date_utc=partition_date_utc or datetime.now(UTC),
        )
        if put_res.is_err:
            return Result.fail(put_res.unwrap_err())

        uri = put_res.unwrap()
        logger.info(
            "claim_check_payload_spilled",
            stream_name=stream_name,
            payload_bytes=size,
            claim_check_uri=uri,
        )
        return Result.ok(
            ClaimCheckEnvelope(
                mode=ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK,
                payload_sha256=digest,
                payload_bytes_length=size,
                inline_bytes=None,
                claim_check_uri=uri,
                content_type=content_type,
                metadata=dict(metadata or {}),
            )
        )

    async def resolve_payload(self, envelope: ClaimCheckEnvelope) -> Result[bytes, DomainError]:
        """Resolve raw payload bytes via bounded streaming decompression and verify size & SHA-256."""
        if envelope.payload_bytes_length > self._max_resolve_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="DECOMPRESSION_LIMIT_EXCEEDED",
                    message=(
                        f"Declared payload length ({envelope.payload_bytes_length} bytes) exceeds "
                        f"resolve ceiling ({self._max_resolve_bytes} bytes)."
                    ),
                    remediation_hint="Raise max_resolve_bytes or stream payload directly.",
                )
            )
        if envelope.mode is ClaimCheckMode.INLINE:
            if envelope.inline_bytes is None:
                return Result.fail(
                    ValidationError(
                        code="INVALID_CLAIM_CHECK_ENVELOPE",
                        message="INLINE ClaimCheckEnvelope is missing inline_bytes.",
                        remediation_hint="Provide inline_bytes for INLINE envelopes.",
                    )
                )
            data = envelope.inline_bytes
        else:
            if not envelope.claim_check_uri or not _is_valid_claim_check_uri(
                envelope.claim_check_uri
            ):
                safe_uri = scrub_string_value(envelope.claim_check_uri or "")
                return Result.fail(
                    ValidationError(
                        code="INVALID_CLAIM_CHECK_URI",
                        message=(
                            f"Claim-Check URI '{safe_uri}' must reside strictly "
                            f"under the '{StorageLayer.CLAIM_CHECK.value}/' storage layer."
                        ),
                        remediation_hint="Only resolve claim-check URIs issued under StorageLayer.CLAIM_CHECK.",
                    )
                )
            stream_res = await self._storage.open_read_stream(envelope.claim_check_uri)
            if stream_res.is_err:
                return Result.fail(stream_res.unwrap_err())
            codec = StorageCodec.detect_from_uri(envelope.claim_check_uri)
            chunks: list[bytes] = []
            async with contextlib.aclosing(
                StorageCodec.iter_decompress_stream(
                    stream_res.unwrap(),
                    codec,
                    max_output_bytes=self._max_resolve_bytes,
                )
            ) as decompressed_stream:
                async for piece_res in decompressed_stream:
                    if piece_res.is_err:
                        return Result.fail(piece_res.unwrap_err())
                    chunks.append(piece_res.unwrap())
            data = b"".join(chunks)

        if len(data) != envelope.payload_bytes_length:
            return Result.fail(
                UpstreamFailureError(
                    code="CLAIM_CHECK_SIZE_MISMATCH",
                    message=(
                        f"Resolved payload length ({len(data)} bytes) does not match "
                        f"expected ({envelope.payload_bytes_length} bytes)."
                    ),
                    remediation_hint="Re-generate claim-check object from authoritative source payload.",
                )
            )
        actual_sha = hashlib.sha256(data).hexdigest()
        if actual_sha != envelope.payload_sha256.strip().lower():
            return Result.fail(
                UpstreamFailureError(
                    code="CLAIM_CHECK_DIGEST_MISMATCH",
                    message=(
                        f"Resolved payload SHA-256 ({actual_sha}) does not match "
                        f"expected ({envelope.payload_sha256})."
                    ),
                    remediation_hint="Re-generate claim-check object from authoritative source payload.",
                )
            )
        return Result.ok(data)
