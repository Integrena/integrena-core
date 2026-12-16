"""Application use cases for AMI Batches, Codec-Aware Bronze Raw Snippets, and Quarantine Workbench."""

from __future__ import annotations

import contextlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime

import structlog

from api.ports import (
    OpsPage,
    OpsStorePort,
    QuarantinePageResultDto,
    QuarantineQueryPort,
    TemporalOpsPort,
)
from audit import OperatorAuditEntry
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    EnergyAuditAction,
)
from seedwork import (
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)
from storage import (
    CompressionCodec,
    ObjectStoragePort,
)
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
    """Lists paginated AMI Batch Manifests through OpsStorePort."""

    def __init__(self, *, ops_store: OpsStorePort) -> None:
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


@dataclass(frozen=True)
class QueryBatchQuarantineQuery:
    """Co-located query DTO for paginated Quarantine Workbench inspection."""

    batch_id: str
    reason_code: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class ReprocessQuarantineCommand:
    """Co-located CQRS command for audited Stage 2 Quarantine Reprocessing."""

    batch_id: str
    actor_subject: str
    reason: str
    audit_metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ReprocessQuarantineResultDto:
    """Outcome of triggering an audited Quarantine Reprocess workflow."""

    batch_id: str
    quarantine_uri: str
    reprocess_workflow_id: str
    audit_log_id: str


class GetRawSnippetUseCase:
    """Fetches a bounded Bronze raw payload byte-range (O(1) range GET or codec-aware decompression)."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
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
                    message="Object storage adapter is not configured on ApiRuntime.",
                    remediation_hint="Wire S3 / RustFS / Local ObjectStoragePort on ApiRuntime.",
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


class QueryBatchQuarantineUseCase:
    """Loads paginated Quarantine Workbench rows for a batch with remediation hints."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        quarantine_query: QuarantineQueryPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._quarantine_query = quarantine_query

    async def execute(
        self, query: QueryBatchQuarantineQuery
    ) -> Result[QuarantinePageResultDto, DomainError]:
        batch = await self._ops_store.get_batch_by_id(query.batch_id)
        if batch is None:
            return Result.fail(
                NotFoundError(
                    code="BATCH_MANIFEST_NOT_FOUND",
                    message=f"Batch '{query.batch_id}' was not found.",
                    remediation_hint="Verify batch_id from GET /api/v1/batches.",
                )
            )
        if not batch.quarantine_uri:
            return Result.ok(QuarantinePageResultDto(batch_id=batch.id, total_count=0, rows=()))
        if self._quarantine_query is None:
            return Result.fail(
                TransientError(
                    code="QUARANTINE_QUERY_UNAVAILABLE",
                    message="Quarantine query adapter is not configured on ApiRuntime.",
                    remediation_hint="Attach ParquetQuarantineQueryAdapter to ApiRuntime.",
                )
            )
        return await self._quarantine_query.query_quarantine_rows(
            batch_id=batch.id,
            quarantine_uri=batch.quarantine_uri,
            reason_code=query.reason_code,
            limit=query.limit,
            offset=query.offset,
        )


class TriggerQuarantineReprocessUseCase:
    """Triggers an audited Stage 2 Quarantine Reprocessing workflow (fail-closed audit intent first)."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        temporal_ops: TemporalOpsPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._temporal_ops = temporal_ops

    async def execute(
        self, cmd: ReprocessQuarantineCommand
    ) -> Result[ReprocessQuarantineResultDto, DomainError]:
        if not cmd.reason.strip():
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="A non-empty audit reason is required to reprocess quarantine rows.",
                    remediation_hint="Supply an incident ticket or explanation in 'reason'.",
                )
            )
        if self._temporal_ops is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured.",
                    remediation_hint="Configure TemporalOpsPort on ApiRuntime to reprocess quarantine.",
                )
            )
        batch = await self._ops_store.get_batch_by_id(cmd.batch_id)
        if batch is None:
            return Result.fail(
                NotFoundError(
                    code="BATCH_MANIFEST_NOT_FOUND",
                    message=f"Batch '{cmd.batch_id}' was not found.",
                    remediation_hint="Verify batch_id before triggering quarantine reprocess.",
                )
            )
        if not batch.quarantine_uri:
            return Result.fail(
                ValidationError(
                    code="NO_QUARANTINE_ARTIFACT",
                    message=f"Batch '{batch.id}' has zero quarantined rows to reprocess.",
                    remediation_hint="Select a batch with quarantined_row_count > 0.",
                )
            )

        # Persist immutable audit intent BEFORE external Temporal side effect (fail-closed NERC CIP).
        meta = dict(cmd.audit_metadata)
        meta["quarantine_uri"] = batch.quarantine_uri
        meta["hes_vendor"] = batch.hes_vendor
        audit_entry = OperatorAuditEntry.create(
            actor_subject=cmd.actor_subject,
            action=EnergyAuditAction.QUARANTINE_REPROCESS.value,
            resource_type="quarantine_batch",
            resource_id=batch.id,
            reason=cmd.reason.strip(),
            metadata=meta,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            logger.error(
                "quarantine_reprocess_audit_persist_failed",
                batch_id=batch.id,
                actor_subject=cmd.actor_subject,
            )
            return Result.fail(audit_res.unwrap_err())

        trigger_res = await self._temporal_ops.trigger_quarantine_reprocess(
            batch_id=batch.id,
            quarantine_uri=batch.quarantine_uri,
            actor_subject=cmd.actor_subject,
            reason=cmd.reason.strip(),
        )
        if trigger_res.is_err:
            err = trigger_res.unwrap_err()
            logger.error(
                "quarantine_reprocess_temporal_trigger_failed",
                batch_id=batch.id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        wf_id = trigger_res.unwrap()
        logger.info(
            "quarantine_reprocess_triggered",
            batch_id=batch.id,
            reprocess_workflow_id=wf_id,
            audit_log_id=audit_entry.id,
            actor_subject=cmd.actor_subject,
        )

        return Result.ok(
            ReprocessQuarantineResultDto(
                batch_id=batch.id,
                quarantine_uri=batch.quarantine_uri,
                reprocess_workflow_id=wf_id,
                audit_log_id=audit_entry.id,
            )
        )
