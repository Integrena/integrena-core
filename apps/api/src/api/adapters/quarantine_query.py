"""Bounded, Parquet-bomb-safe Quarantine Workbench adapter aligned with QUARANTINE_READINGS_SCHEMA."""

from __future__ import annotations

import asyncio
import io

import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from ami import ObjectStoragePort
from api.ports import QuarantinePageResultDto, QuarantineQueryPort, QuarantineRowDto
from canonical import DomainError, QuarantineReasonCode, Result

logger = structlog.get_logger(__name__)

MAX_UNCOMPRESSED_QUARANTINE_BYTES = 256 * 1024 * 1024  # 256 MiB Parquet-bomb ceiling
_ITER_BATCH_ROWS = 8_192
_PROJECTED_COLUMNS: tuple[str, ...] = (
    "meter_serial",
    "reason_code",
    "reason_detail",
    "remediation_hint",
    "raw_measured_at",
    "raw_captured_at",
    "obis_code",
    "raw_value",
    "raw_byte_offset",
    "raw_byte_length",
)


class _ParquetBombError(Exception):
    """Raised when a Quarantine Parquet file exceeds uncompressed or materialized memory bounds."""


def remediation_hint_for_quarantine_code(reason_code: str) -> str:
    """Return the canonical plain-English remediation hint for a QuarantineReasonCode."""
    try:
        return QuarantineReasonCode(reason_code.strip().upper()).remediation_hint
    except ValueError:
        return "Inspect the raw Bronze payload snippet and batch lineage to diagnose the validation failure."


def _to_optional_str(val: object) -> str | None:
    if val is None:
        return None
    return str(val)


def _to_optional_int(val: object) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val
    try:
        return int(str(val))
    except ValueError:
        return None


def _read_quarantine_parquet_sync(
    parquet_bytes: bytes,
    *,
    batch_id: str,
    reason_code: str | None,
    limit: int,
    offset: int,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_QUARANTINE_BYTES,
) -> QuarantinePageResultDto:
    pf = pq.ParquetFile(io.BytesIO(parquet_bytes))
    metadata = pf.metadata
    if metadata is not None:
        total_uncompressed = sum(
            metadata.row_group(rg_idx).total_byte_size for rg_idx in range(metadata.num_row_groups)
        )
        if total_uncompressed > max_uncompressed_bytes:
            raise _ParquetBombError(
                f"Quarantine Parquet uncompressed size ({total_uncompressed} bytes) exceeds "
                f"safety limit ({max_uncompressed_bytes} bytes)."
            )

    schema_names = set(pf.schema_arrow.names)
    projected = [col for col in _PROJECTED_COLUMNS if col in schema_names]
    clean_reason = reason_code.strip().upper() if reason_code and reason_code.strip() else None

    matched_total = 0
    materialized_bytes = 0
    page_rows: list[QuarantineRowDto] = []
    window_end = offset + limit

    for record_batch in pf.iter_batches(batch_size=_ITER_BATCH_ROWS, columns=projected or None):
        materialized_bytes += int(record_batch.nbytes)
        if materialized_bytes > max_uncompressed_bytes:
            raise _ParquetBombError(
                f"Quarantine Parquet materialized size ({materialized_bytes} bytes) exceeds "
                f"safety limit ({max_uncompressed_bytes} bytes)."
            )
        num_rows = record_batch.num_rows
        if num_rows == 0:
            continue
        col_data: dict[str, list[object]] = {
            name: record_batch.column(idx).to_pylist()
            for idx, name in enumerate(record_batch.schema.names)
        }
        reason_col = col_data.get("reason_code")
        meter_col = col_data.get("meter_serial")
        measured_col = col_data.get("raw_measured_at")
        captured_col = col_data.get("raw_captured_at")
        obis_col = col_data.get("obis_code")
        raw_val_col = col_data.get("raw_value")
        detail_col = col_data.get("reason_detail")
        hint_col = col_data.get("remediation_hint")
        offset_col = col_data.get("raw_byte_offset")
        length_col = col_data.get("raw_byte_length")

        for i in range(num_rows):
            row_reason_raw = reason_col[i] if reason_col is not None else None
            row_reason = str(row_reason_raw) if row_reason_raw is not None else "PARSE_FAILURE"
            if clean_reason is not None and row_reason.strip().upper() != clean_reason:
                continue
            if offset <= matched_total < window_end:
                stored_hint = _to_optional_str(hint_col[i]) if hint_col is not None else None
                hint = (
                    stored_hint
                    if stored_hint and stored_hint.strip()
                    else remediation_hint_for_quarantine_code(row_reason)
                )
                ts_val = (
                    measured_col[i]
                    if measured_col is not None and measured_col[i] is not None
                    else (captured_col[i] if captured_col is not None else None)
                )
                page_rows.append(
                    QuarantineRowDto(
                        meter_serial=(
                            str(meter_col[i])
                            if meter_col is not None and meter_col[i] is not None
                            else "UNKNOWN"
                        ),
                        reason_code=row_reason,
                        remediation_hint=hint,
                        interval_start_utc=_to_optional_str(ts_val),
                        obis_code=(_to_optional_str(obis_col[i]) if obis_col is not None else None),
                        raw_value=(
                            _to_optional_str(raw_val_col[i]) if raw_val_col is not None else None
                        ),
                        detail=(
                            _to_optional_str(detail_col[i]) if detail_col is not None else None
                        ),
                        raw_byte_offset=(
                            _to_optional_int(offset_col[i]) if offset_col is not None else None
                        ),
                        raw_byte_length=(
                            _to_optional_int(length_col[i]) if length_col is not None else None
                        ),
                    )
                )
            matched_total += 1
            if clean_reason is None and metadata is not None and matched_total >= window_end:
                return QuarantinePageResultDto(
                    batch_id=batch_id,
                    total_count=int(metadata.num_rows),
                    rows=tuple(page_rows),
                )

    return QuarantinePageResultDto(
        batch_id=batch_id,
        total_count=matched_total,
        rows=tuple(page_rows),
    )


class ParquetQuarantineQueryAdapter(QuarantineQueryPort):
    """Streaming PyArrow Quarantine Parquet query adapter with bomb checks & column projection."""

    def __init__(
        self,
        *,
        object_storage: ObjectStoragePort,
        max_uncompressed_bytes: int = MAX_UNCOMPRESSED_QUARANTINE_BYTES,
    ) -> None:
        self._object_storage = object_storage
        self._max_uncompressed_bytes = max_uncompressed_bytes

    async def query_quarantine_rows(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        reason_code: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Result[QuarantinePageResultDto, DomainError]:
        if isinstance(limit, bool) or limit <= 0 or limit > 500:
            return Result.fail(
                DomainError(
                    code="INVALID_PAGINATION",
                    message="limit must be an integer between 1 and 500.",
                    remediation_hint="Pass limit in [1, 500].",
                    retryable=False,
                )
            )
        if isinstance(offset, bool) or offset < 0:
            return Result.fail(
                DomainError(
                    code="INVALID_PAGINATION",
                    message="offset must be a non-negative integer.",
                    remediation_hint="Pass offset >= 0.",
                    retryable=False,
                )
            )
        blob_res = await self._object_storage.get_bytes(quarantine_uri)
        if blob_res.is_err:
            err = blob_res.unwrap_err()
            logger.error(
                "quarantine_object_fetch_failed",
                batch_id=batch_id,
                error_code=err.code,
            )
            return Result.fail(err)
        try:
            page = await asyncio.to_thread(
                _read_quarantine_parquet_sync,
                blob_res.unwrap(),
                batch_id=batch_id,
                reason_code=reason_code,
                limit=limit,
                offset=offset,
                max_uncompressed_bytes=self._max_uncompressed_bytes,
            )
        except _ParquetBombError as exc:
            logger.exception("quarantine_parquet_bomb_detected", batch_id=batch_id)
            return Result.fail(
                DomainError(
                    code="PARQUET_BOMB_DETECTED",
                    message=str(exc),
                    remediation_hint="Investigate the quarantine artifact size before reprocessing.",
                    retryable=False,
                )
            )
        except (pa.ArrowException, OSError, ValueError) as exc:
            logger.exception("quarantine_parquet_read_failed", batch_id=batch_id)
            return Result.fail(
                DomainError(
                    code="QUARANTINE_READ_ERROR",
                    message=f"Failed to read quarantine parquet for batch '{batch_id}': {exc}",
                    remediation_hint="Verify quarantine_uri points to a valid Quarantine Parquet artifact.",
                    retryable=False,
                )
            )
        return Result.ok(page)
