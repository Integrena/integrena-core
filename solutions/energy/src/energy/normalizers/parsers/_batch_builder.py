"""True bounded-RAM BinaryIO streaming JSON, NDJSON, CSV, and XXE-safe XML primitives."""

from __future__ import annotations

import csv
import io
import json
import math
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import BinaryIO

import pyarrow as pa
from lxml import etree

from energy.entities.models import (
    ProfileType,
    QualityFlag,
    QuarantineReasonCode,
)
from energy.logic.vee.ports.storage import BatchIngestContext
from energy.logic.vee.schemas.arrow_schemas import RAW_PARSED_SCHEMA
from seedwork import DomainError, Result, ValidationError

DEFAULT_IMPORT_OBIS = "1-0:1.8.0*255"
DEFAULT_EXPORT_OBIS = "1-0:2.8.0*255"

_UTF8_BOM = b"\xef\xbb\xbf"
_FORBIDDEN_XML_DECL_RE = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_JSON_WS_BYTES = frozenset(b" \t\r\n")
_CSV_STREAM_PEEK = 4096
_STREAM_WINDOW_CHUNK_BYTES = 256 * 1024
_MAX_JSON_RECORD_BYTES = 16 * 1024 * 1024
_MAX_CSV_RECORD_BYTES = 1024 * 1024
_MAX_CSV_CONTINUATION_LINES = 64
_MAX_XML_TEE_BYTES = 32 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class RawParsedRow:
    """Intermediate typed row flushed in bounded chunks into a PyArrow RecordBatch.

    ``row_index`` is assigned monotonically in a single place inside ``chunk_rows()``.
    """

    meter_serial: str | None
    service_point_id: str | None
    profile_type: str
    obis_code: str | None
    raw_captured_at: str | None
    raw_measured_at: str | None
    interval_minutes: int | None
    raw_value: str | None
    unit: str | None
    revision: int
    status_word: int
    reading_reason: int | None
    data_source: int | None
    voltage_v: float | None
    vendor_quality_flag: str | None
    raw_byte_offset: int
    raw_byte_length: int
    parse_error_code: str | None = None
    parse_error_detail: str | None = None


def validate_parse_stream_inputs(
    stream: BinaryIO,
    *,
    chunk_size: int,
) -> DomainError | None:
    """Eagerly validate parser inputs before returning a lazy RecordBatch iterator."""
    if chunk_size <= 0:
        return ValidationError(
            code="INVALID_CHUNK_SIZE",
            message=f"chunk_size must be positive, got {chunk_size}.",
            remediation_hint="Provide a positive integer chunk_size (e.g. 50_000).",
        )
    if not stream.seekable():
        return ValidationError(
            code="NON_SEEKABLE_STREAM",
            message="AMI vendor parser requires a seekable BinaryIO stream.",
            remediation_hint="Buffer or spool compressed streams into a seekable TemporaryFile first.",
        )
    return None


def first_present(mapping: Mapping[str, object], *keys: str) -> object | None:
    """Return the first non-None, non-blank value without treating numeric 0 or 0.0 as falsy."""
    for key in keys:
        if key not in mapping:
            continue
        val = mapping[key]
        if val is None:
            continue
        if isinstance(val, str) and not val.strip():
            continue
        return val
    return None


def coerce_optional_str(value: object) -> str | None:
    """Convert non-empty non-bool scalars to stripped str; preserve '0' and '0.0'."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text if text else None


def coerce_optional_int(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def coerce_optional_float(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = float(text)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def map_vendor_quality(
    raw_quality: object,
    mapping: Mapping[str, QualityFlag],
    *,
    missing_default: QualityFlag = QualityFlag.RAW_UNVALIDATED,
) -> str:
    """Map vendor-specific quality tokens onto canonical QualityFlag values.

    Missing/blank quality fields fall back to ``missing_default``. Any unrecognized non-empty
    token ALWAYS maps to ``RAW_UNVALIDATED`` (never silently promoted to ``VALIDATED``).
    """
    token = coerce_optional_str(raw_quality)
    if token is None:
        return missing_default.value
    upper = token.upper()
    if upper in mapping:
        return mapping[upper].value
    try:
        return QualityFlag(upper).value
    except ValueError:
        return QualityFlag.RAW_UNVALIDATED.value


def resolve_profile_type(raw_profile: object, default: ProfileType) -> str:
    token = coerce_optional_str(raw_profile)
    if token is None:
        return default.value
    try:
        return ProfileType(token.upper()).value
    except ValueError:
        return default.value


def default_interval_minutes_for_profile(
    interval_minutes: int | None,
    profile_type: str,
) -> int | None:
    """Default interval_minutes to 15 only for INTERVAL_LOAD profiles; keep None otherwise."""
    if interval_minutes is not None:
        return interval_minutes
    if profile_type == ProfileType.INTERVAL_LOAD.value:
        return 15
    return None


def make_malformed_row(
    *,
    context: BatchIngestContext,
    byte_offset: int,
    byte_length: int,
    detail: str,
    meter_serial: str | None = None,
    raw_captured_at: str | None = None,
) -> RawParsedRow:
    """Build a uniform Quarantine-and-Continue row for a single malformed source record."""
    return RawParsedRow(
        meter_serial=meter_serial if meter_serial is not None else context.default_meter_serial,
        service_point_id=None,
        profile_type=context.default_profile_type.value,
        obis_code=None,
        raw_captured_at=raw_captured_at,
        raw_measured_at=raw_captured_at,
        interval_minutes=None,
        raw_value=None,
        unit=None,
        revision=0,
        status_word=0,
        reading_reason=None,
        data_source=None,
        voltage_v=None,
        vendor_quality_flag=None,
        raw_byte_offset=byte_offset,
        raw_byte_length=byte_length,
        parse_error_code=QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value,
        parse_error_detail=detail,
    )


def emit_dual_channel_rows(
    *,
    meter_serial: str | None,
    service_point_id: str | None,
    profile_type: str,
    explicit_obis: str | None,
    raw_captured_at: str | None,
    raw_measured_at: str | None,
    interval_minutes: int | None,
    delivered_raw: str | None,
    received_raw: str | None,
    unit: str,
    revision: int,
    status_word: int,
    voltage_v: float | None,
    quality_flag: str,
    byte_offset: int,
    byte_length: int,
    vendor_label: str,
) -> Iterator[RawParsedRow]:
    """Emit import (1.8.0) and/or export (2.8.0) rows while preserving valid 0.0 readings."""
    emitted_import = False
    if delivered_raw is not None:
        yield RawParsedRow(
            meter_serial=meter_serial,
            service_point_id=service_point_id,
            profile_type=profile_type,
            obis_code=explicit_obis or DEFAULT_IMPORT_OBIS,
            raw_captured_at=raw_captured_at,
            raw_measured_at=raw_measured_at,
            interval_minutes=interval_minutes,
            raw_value=delivered_raw,
            unit=unit,
            revision=revision,
            status_word=status_word,
            reading_reason=None,
            data_source=None,
            voltage_v=voltage_v,
            vendor_quality_flag=quality_flag,
            raw_byte_offset=byte_offset,
            raw_byte_length=byte_length,
        )
        emitted_import = True

    if received_raw is not None:
        yield RawParsedRow(
            meter_serial=meter_serial,
            service_point_id=service_point_id,
            profile_type=profile_type,
            obis_code=DEFAULT_EXPORT_OBIS,
            raw_captured_at=raw_captured_at,
            raw_measured_at=raw_measured_at,
            interval_minutes=interval_minutes,
            raw_value=received_raw,
            unit=unit,
            revision=revision,
            status_word=status_word,
            reading_reason=None,
            data_source=None,
            voltage_v=voltage_v,
            vendor_quality_flag=quality_flag,
            raw_byte_offset=byte_offset,
            raw_byte_length=byte_length,
        )
        return

    if not emitted_import:
        yield RawParsedRow(
            meter_serial=meter_serial,
            service_point_id=service_point_id,
            profile_type=profile_type,
            obis_code=explicit_obis or DEFAULT_IMPORT_OBIS,
            raw_captured_at=raw_captured_at,
            raw_measured_at=raw_measured_at,
            interval_minutes=interval_minutes,
            raw_value=None,
            unit=unit,
            revision=revision,
            status_word=status_word,
            reading_reason=None,
            data_source=None,
            voltage_v=voltage_v,
            vendor_quality_flag=quality_flag,
            raw_byte_offset=byte_offset,
            raw_byte_length=byte_length,
            parse_error_code=QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value,
            parse_error_detail=f"{vendor_label} record missing energy measurement value.",
        )


def rows_to_record_batch(
    rows: list[RawParsedRow],
    *,
    start_row_index: int = 0,
) -> pa.RecordBatch:
    """Convert a bounded list of RawParsedRow objects into a RAW_PARSED_SCHEMA RecordBatch."""
    count = len(rows)
    return pa.RecordBatch.from_arrays(
        [
            pa.array(range(start_row_index, start_row_index + count), type=pa.int64()),
            pa.array([r.meter_serial for r in rows], type=pa.string()),
            pa.array([r.service_point_id for r in rows], type=pa.string()),
            pa.array([r.profile_type for r in rows], type=pa.string()),
            pa.array([r.obis_code for r in rows], type=pa.string()),
            pa.array([r.raw_captured_at for r in rows], type=pa.string()),
            pa.array([r.raw_measured_at for r in rows], type=pa.string()),
            pa.array([r.interval_minutes for r in rows], type=pa.int32()),
            pa.array([r.raw_value for r in rows], type=pa.string()),
            pa.array([r.unit for r in rows], type=pa.string()),
            pa.array([r.revision for r in rows], type=pa.int32()),
            pa.array([r.status_word for r in rows], type=pa.int64()),
            pa.array([r.reading_reason for r in rows], type=pa.int32()),
            pa.array([r.data_source for r in rows], type=pa.int32()),
            pa.array([r.voltage_v for r in rows], type=pa.float64()),
            pa.array([r.vendor_quality_flag for r in rows], type=pa.string()),
            pa.array([r.raw_byte_offset for r in rows], type=pa.int64()),
            pa.array([r.raw_byte_length for r in rows], type=pa.int32()),
            pa.array([r.parse_error_code for r in rows], type=pa.string()),
            pa.array([r.parse_error_detail for r in rows], type=pa.string()),
        ],
        schema=RAW_PARSED_SCHEMA,
    )


def chunk_rows(
    rows: Iterator[RawParsedRow],
    *,
    chunk_size: int,
) -> Iterator[pa.RecordBatch]:
    """Yield bounded-RAM PyArrow RecordBatch chunks assigning sequential row_index centrally."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    buffer: list[RawParsedRow] = []
    next_index = 0
    for row in rows:
        buffer.append(row)
        if len(buffer) >= chunk_size:
            yield rows_to_record_batch(buffer, start_row_index=next_index)
            next_index += len(buffer)
            buffer.clear()
    if buffer:
        yield rows_to_record_batch(buffer, start_row_index=next_index)


def peek_stream_prefix(stream: BinaryIO, size: int = _CSV_STREAM_PEEK) -> bytes:
    """Peek up to ``size`` bytes from a seekable BinaryIO stream without advancing its cursor."""
    pos = stream.tell()
    data = stream.read(size)
    stream.seek(pos)
    return data


# ---------------------------------------------------------------------------
# True Bounded-RAM Streaming JSON / NDJSON Scanner (O(N) native UTF-8 offsets)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JsonByteSpan:
    """Decoded JSON record paired with its exact native UTF-8 byte offset and length."""

    value: object
    byte_offset: int
    byte_length: int
    raw_bytes: bytes = b""
    decode_error: str | None = None


class _StreamingByteWindow:
    """Rolling bounded byte window over a BinaryIO stream for O(1)-RAM structural scanning."""

    def __init__(
        self,
        stream: BinaryIO,
        *,
        start_offset: int = 0,
        chunk_bytes: int = _STREAM_WINDOW_CHUNK_BYTES,
        max_window_bytes: int = _MAX_JSON_RECORD_BYTES,
    ) -> None:
        self._stream = stream
        self._stream.seek(start_offset)
        self.buf = bytearray()
        self.base_offset = start_offset
        self.eof = False
        self._chunk_bytes = chunk_bytes
        self._max_window_bytes = max_window_bytes

    def ensure(self, required_len: int) -> bool:
        """Read from stream until ``len(self.buf) >= required_len`` or EOF."""
        while len(self.buf) < required_len and not self.eof:
            if len(self.buf) >= self._max_window_bytes:
                raise ValueError(
                    f"Single JSON record exceeds maximum streaming window ({self._max_window_bytes} bytes)"
                )
            to_read = min(self._chunk_bytes, self._max_window_bytes - len(self.buf))
            chunk = self._stream.read(to_read)
            if not chunk:
                self.eof = True
                break
            self.buf.extend(chunk)
        return len(self.buf) >= required_len

    def compact(self, count: int) -> None:
        if count <= 0:
            return
        del self.buf[:count]
        self.base_offset += count

    def skip_ws_from(self, pos: int) -> int:
        while True:
            while pos < len(self.buf) and self.buf[pos] in _JSON_WS_BYTES:
                pos += 1
            if pos < len(self.buf) or self.eof:
                return pos
            if not self.ensure(pos + 1):
                return pos


def _skip_ws_bytes(buf: bytes | bytearray, pos: int, end: int) -> int:
    while pos < end and buf[pos] in _JSON_WS_BYTES:
        pos += 1
    return pos


def _scan_json_string_end(buf: bytes | bytearray, pos: int, end: int) -> int:
    """Return index immediately after closing '"' of a JSON string starting at buf[pos] == '"'."""
    pos += 1
    while pos < end:
        b = buf[pos]
        if b == 0x5C:  # '\\'
            pos += 2
            continue
        if b == 0x22:  # '"'
            return pos + 1
        pos += 1
    raise ValueError("Unterminated JSON string literal")


def _scan_json_value_end(buf: bytes | bytearray, pos: int, end: int) -> int:
    """Return byte index immediately after the JSON value starting at ``pos`` with strict stack matching."""
    pos = _skip_ws_bytes(buf, pos, end)
    if pos >= end:
        raise ValueError("Unexpected end of JSON input")
    first = buf[pos]
    if first == 0x22:  # '"'
        return _scan_json_string_end(buf, pos, end)
    if first in (0x7B, 0x5B):  # '{' or '['
        stack: list[int] = []
        i = pos
        while i < end:
            b = buf[i]
            if b == 0x22:  # '"'
                i = _scan_json_string_end(buf, i, end)
                continue
            if b == 0x7B:  # '{'
                stack.append(0x7D)  # expect '}'
            elif b == 0x5B:  # '['
                stack.append(0x5D)  # expect ']'
            elif b in (0x7D, 0x5D):
                if not stack or stack.pop() != b:
                    raise ValueError("Mismatched closing delimiter in JSON structure")
                if not stack:
                    return i + 1
            i += 1
        raise ValueError("Unterminated JSON object or array")
    # Primitive (number, true, false, null)
    i = pos
    while i < end and buf[i] not in b" \t\r\n,]}":
        i += 1
    if i == pos:
        raise ValueError(f"Unexpected token 0x{first:02x} in JSON value")
    return i


def _scan_window_string_end(window: _StreamingByteWindow, pos: int) -> int:
    pos += 1
    while True:
        if pos >= len(window.buf) and not window.ensure(pos + 1):
            raise ValueError("Unterminated JSON string literal")
        b = window.buf[pos]
        if b == 0x5C:  # '\\'
            pos += 2
            if pos > len(window.buf):
                window.ensure(pos)
            continue
        if b == 0x22:  # '"'
            return pos + 1
        pos += 1


def _scan_window_value_end(window: _StreamingByteWindow, pos: int) -> int:
    pos = window.skip_ws_from(pos)
    if pos >= len(window.buf) and not window.ensure(pos + 1):
        raise ValueError("Unexpected end of JSON input")
    first = window.buf[pos]
    if first == 0x22:
        return _scan_window_string_end(window, pos)
    if first in (0x7B, 0x5B):
        stack: list[int] = []
        i = pos
        while True:
            if i >= len(window.buf) and not window.ensure(i + 1):
                raise ValueError("Unterminated JSON object or array")
            b = window.buf[i]
            if b == 0x22:
                i = _scan_window_string_end(window, i)
                continue
            if b == 0x7B:
                stack.append(0x7D)
            elif b == 0x5B:
                stack.append(0x5D)
            elif b in (0x7D, 0x5D):
                if not stack or stack.pop() != b:
                    raise ValueError("Mismatched closing delimiter in JSON structure")
                if not stack:
                    return i + 1
            i += 1
    i = pos
    while True:
        if i >= len(window.buf) and not window.ensure(i + 1):
            break
        if window.buf[i] in b" \t\r\n,]}":
            break
        i += 1
    if i == pos:
        raise ValueError(f"Unexpected token 0x{first:02x} in JSON value")
    return i


def _iter_streaming_json_array(window: _StreamingByteWindow) -> Iterator[JsonByteSpan]:
    """Stream elements of a JSON array in O(1) RAM from a rolling window positioned at '['."""
    pos = window.skip_ws_from(0)
    if pos >= len(window.buf) or window.buf[pos] != 0x5B:
        yield JsonByteSpan(
            value=None,
            byte_offset=window.base_offset + pos,
            byte_length=0,
            decode_error="Expected '[' at start of JSON array.",
        )
        return
    window.compact(pos + 1)

    pos = window.skip_ws_from(0)
    window.compact(pos)
    if len(window.buf) > 0 and window.buf[0] == 0x5D:  # empty '[]'
        window.compact(1)
        return

    while True:
        pos = window.skip_ws_from(0)
        window.compact(pos)
        if not window.buf and not window.ensure(1):
            yield JsonByteSpan(
                value=None,
                byte_offset=window.base_offset,
                byte_length=0,
                decode_error="Unterminated JSON array (missing ']').",
            )
            return

        elem_offset = window.base_offset
        try:
            elem_end = _scan_window_value_end(window, 0)
        except ValueError as exc:
            sample = bytes(window.buf[:4096])
            yield JsonByteSpan(
                value=None,
                byte_offset=elem_offset,
                byte_length=len(sample),
                raw_bytes=sample,
                decode_error=f"Malformed JSON array element: {exc}",
            )
            return

        elem_bytes = bytes(window.buf[:elem_end])
        window.compact(elem_end)

        try:
            parsed = json.loads(elem_bytes.decode("utf-8"))
            yield JsonByteSpan(
                value=parsed,
                byte_offset=elem_offset,
                byte_length=len(elem_bytes),
                raw_bytes=elem_bytes,
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            yield JsonByteSpan(
                value=None,
                byte_offset=elem_offset,
                byte_length=len(elem_bytes),
                raw_bytes=elem_bytes,
                decode_error=f"Malformed JSON array element: {exc}",
            )

        sep_pos = window.skip_ws_from(0)
        window.compact(sep_pos)
        if not window.buf and not window.ensure(1):
            yield JsonByteSpan(
                value=None,
                byte_offset=window.base_offset,
                byte_length=0,
                decode_error="Unterminated JSON array (missing ']').",
            )
            return

        sep = window.buf[0]
        if sep == 0x5D:  # ']'
            window.compact(1)
            return
        if sep == 0x2C:  # ','
            window.compact(1)
            nxt = window.skip_ws_from(0)
            window.compact(nxt)
            if window.buf and window.buf[0] == 0x5D:
                yield JsonByteSpan(
                    value=None,
                    byte_offset=window.base_offset,
                    byte_length=1,
                    raw_bytes=b"]",
                    decode_error="Trailing comma in JSON array.",
                )
                return
            continue
        yield JsonByteSpan(
            value=None,
            byte_offset=window.base_offset,
            byte_length=1,
            raw_bytes=bytes(window.buf[:1]),
            decode_error=f"Expected ',' or ']' in JSON array at byte offset {window.base_offset}.",
        )
        return


def iter_json_array_byte_spans(
    buf: bytes,
    *,
    array_start: int,
    base_offset: int = 0,
    array_end: int | None = None,
) -> Iterator[JsonByteSpan]:
    """Structurally iterate elements of an in-memory JSON array in native UTF-8 bytes."""
    end = len(buf) if array_end is None else array_end
    pos = _skip_ws_bytes(buf, array_start, end)
    if pos >= end or buf[pos] != 0x5B:  # '['
        raise ValueError("Expected '[' at start of JSON array")
    pos += 1
    pos = _skip_ws_bytes(buf, pos, end)
    if pos < end and buf[pos] == 0x5D:  # ']'
        return

    while pos < end:
        elem_start = _skip_ws_bytes(buf, pos, end)
        try:
            elem_end = _scan_json_value_end(buf, elem_start, end)
        except ValueError as exc:
            sample = buf[elem_start : min(end, elem_start + 4096)]
            yield JsonByteSpan(
                value=None,
                byte_offset=base_offset + elem_start,
                byte_length=len(sample),
                raw_bytes=sample,
                decode_error=f"Malformed JSON array element: {exc}",
            )
            return
        elem_bytes = buf[elem_start:elem_end]
        try:
            parsed = json.loads(elem_bytes.decode("utf-8"))
            yield JsonByteSpan(
                value=parsed,
                byte_offset=base_offset + elem_start,
                byte_length=elem_end - elem_start,
                raw_bytes=elem_bytes,
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            yield JsonByteSpan(
                value=None,
                byte_offset=base_offset + elem_start,
                byte_length=elem_end - elem_start,
                raw_bytes=elem_bytes,
                decode_error=f"Malformed JSON array element: {exc}",
            )
        pos = _skip_ws_bytes(buf, elem_end, end)
        if pos >= end:
            yield JsonByteSpan(
                value=None,
                byte_offset=base_offset + end,
                byte_length=0,
                decode_error="Unterminated JSON array (missing ']').",
            )
            return
        sep = buf[pos]
        if sep == 0x2C:  # ','
            pos = _skip_ws_bytes(buf, pos + 1, end)
            if pos < end and buf[pos] == 0x5D:
                yield JsonByteSpan(
                    value=None,
                    byte_offset=base_offset + pos,
                    byte_length=1,
                    raw_bytes=b"]",
                    decode_error="Trailing comma in JSON array.",
                )
                return
            continue
        if sep == 0x5D:  # ']'
            return
        yield JsonByteSpan(
            value=None,
            byte_offset=base_offset + pos,
            byte_length=1,
            raw_bytes=buf[pos : pos + 1],
            decode_error=f"Expected ',' or ']' in JSON array at byte offset {base_offset + pos}.",
        )
        return


def find_direct_object_field_bytes(
    obj_bytes: bytes,
    target_key: str,
) -> tuple[int, int] | None:
    """Locate the (value_start, value_end) byte span of a DIRECT top-level key in a JSON object.

    Walks keys structurally at depth 1 — never matches keys inside nested objects or string values!
    """
    end = len(obj_bytes)
    pos = _skip_ws_bytes(obj_bytes, 0, end)
    if pos >= end or obj_bytes[pos] != 0x7B:  # '{'
        return None
    pos = _skip_ws_bytes(obj_bytes, pos + 1, end)
    if pos < end and obj_bytes[pos] == 0x7D:  # '}'
        return None

    try:
        while pos < end:
            key_start = _skip_ws_bytes(obj_bytes, pos, end)
            if key_start >= end or obj_bytes[key_start] != 0x22:
                return None
            key_end = _scan_json_string_end(obj_bytes, key_start, end)
            key_str = str(json.loads(obj_bytes[key_start:key_end].decode("utf-8")))
            colon_pos = _skip_ws_bytes(obj_bytes, key_end, end)
            if colon_pos >= end or obj_bytes[colon_pos] != 0x3A:  # ':'
                return None
            val_start = _skip_ws_bytes(obj_bytes, colon_pos + 1, end)
            val_end = _scan_json_value_end(obj_bytes, val_start, end)
            if key_str == target_key:
                return val_start, val_end
            pos = _skip_ws_bytes(obj_bytes, val_end, end)
            if pos < end and obj_bytes[pos] == 0x2C:  # ','
                pos += 1
                continue
            return None
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return None


def _find_wrapped_array_offset_streaming(
    stream: BinaryIO,
    *,
    obj_start_offset: int,
    container_keys: frozenset[str],
) -> int | None:
    """Stream top-level keys of a root JSON object to locate a wrapped container array offset."""
    if not container_keys:
        return None
    window = _StreamingByteWindow(stream, start_offset=obj_start_offset)
    pos = window.skip_ws_from(0)
    if pos >= len(window.buf) or window.buf[pos] != 0x7B:
        return None
    window.compact(pos + 1)

    try:
        while True:
            pos = window.skip_ws_from(0)
            window.compact(pos)
            if not window.buf and not window.ensure(1):
                return None
            if window.buf[0] == 0x7D:  # '}'
                return None
            if window.buf[0] != 0x22:  # '"'
                return None
            key_end = _scan_window_string_end(window, 0)
            key_bytes = bytes(window.buf[:key_end])
            key_str = str(json.loads(key_bytes.decode("utf-8")))
            window.compact(key_end)

            colon_pos = window.skip_ws_from(0)
            window.compact(colon_pos)
            if not window.buf or window.buf[0] != 0x3A:
                return None
            window.compact(1)

            val_pos = window.skip_ws_from(0)
            window.compact(val_pos)
            if not window.buf and not window.ensure(1):
                return None
            if key_str in container_keys and window.buf[0] == 0x5B:  # '['
                return window.base_offset

            # Skip non-matching value cleanly
            val_end = _scan_window_value_end(window, 0)
            window.compact(val_end)
            sep_pos = window.skip_ws_from(0)
            window.compact(sep_pos)
            if not window.buf or window.buf[0] != 0x2C:
                return None
            window.compact(1)
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _iter_ndjson_stream(stream: BinaryIO) -> Iterator[JsonByteSpan]:
    """Stream NDJSON line-by-line in O(1) RAM while quarantining malformed lines (including line 1)."""
    stream.seek(0)
    is_first = True
    while True:
        line_offset = stream.tell()
        raw_line = stream.readline()
        if not raw_line:
            break
        if is_first and raw_line.startswith(_UTF8_BOM):
            raw_line = raw_line[len(_UTF8_BOM) :]
            line_offset += len(_UTF8_BOM)
        is_first = False
        stripped = raw_line.strip()
        if not stripped:
            continue
        leading = raw_line.find(stripped)
        abs_offset = line_offset + max(0, leading)
        try:
            decoded_text = stripped.decode("utf-8")
            parsed = json.loads(decoded_text)
            yield JsonByteSpan(
                value=parsed,
                byte_offset=abs_offset,
                byte_length=len(stripped),
                raw_bytes=stripped,
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            yield JsonByteSpan(
                value=None,
                byte_offset=abs_offset,
                byte_length=len(stripped),
                raw_bytes=stripped,
                decode_error=f"Malformed NDJSON line: {exc}",
            )


def iter_json_stream_spans(
    stream: BinaryIO,
    *,
    container_keys: tuple[str, ...] = ("readings", "records", "value", "data", "items"),
) -> Result[Iterator[JsonByteSpan], DomainError]:
    """Stream JSON array, object-wrapped array, single object, or NDJSON in bounded RAM."""
    if not stream.seekable():
        return Result.fail(
            ValidationError(
                code="NON_SEEKABLE_STREAM",
                message="JSON streaming parser requires a seekable BinaryIO stream.",
                remediation_hint="Spool incoming streams into a seekable file handle before parsing.",
            )
        )
    stream.seek(0)
    prefix = peek_stream_prefix(stream, 8192)
    bom_offset = 0
    if prefix.startswith(_UTF8_BOM):
        prefix = prefix[len(_UTF8_BOM) :]
        bom_offset = len(_UTF8_BOM)
    ws_offset = _skip_ws_bytes(prefix, 0, len(prefix))
    if ws_offset >= len(prefix):
        # Handle files with >8 KiB leading whitespace gracefully
        window_ws = _StreamingByteWindow(stream, start_offset=bom_offset)
        pos_ws = window_ws.skip_ws_from(0)
        if pos_ws >= len(window_ws.buf):
            return Result.ok(iter(()))
        first_byte = window_ws.buf[pos_ws]
        start_abs_offset = window_ws.base_offset + pos_ws
    else:
        first_byte = prefix[ws_offset]
        start_abs_offset = bom_offset + ws_offset

    if first_byte not in (0x5B, 0x7B):  # '[' or '{'
        return Result.fail(
            ValidationError(
                code="MALFORMED_JSON_PAYLOAD",
                message="JSON payload must start with '[' or '{'.",
                remediation_hint="Verify the Bronze file matches the configured vendor format.",
            )
        )

    if first_byte == 0x5B:  # '[' — true bounded-RAM streaming JSON array
        window = _StreamingByteWindow(stream, start_offset=start_abs_offset)
        window.ensure(2)
        next_pos = window.skip_ws_from(1)
        if next_pos >= len(window.buf) and not window.ensure(next_pos + 1):
            return Result.fail(
                ValidationError(
                    code="MALFORMED_JSON_PAYLOAD",
                    message="Unterminated JSON array payload.",
                    remediation_hint="Inspect Bronze file JSON syntax.",
                )
            )
        if window.buf[next_pos] != 0x5D:
            try:
                _scan_window_value_end(window, next_pos)
            except ValueError as exc:
                return Result.fail(
                    ValidationError(
                        code="MALFORMED_JSON_PAYLOAD",
                        message=f"Invalid JSON array payload: {exc}",
                        remediation_hint="Inspect Bronze file JSON syntax.",
                    )
                )
        return Result.ok(_iter_streaming_json_array(window))

    # Starts with '{': detect NDJSON early before scanning
    lines_in_prefix = [ln.strip() for ln in prefix.splitlines() if ln.strip()]
    if len(lines_in_prefix) >= 2 and lines_in_prefix[1].startswith(b"{"):
        return Result.ok(_iter_ndjson_stream(stream))

    # Check for wrapped array container key in O(1) RAM before reading a full object
    wrapped_offset = _find_wrapped_array_offset_streaming(
        stream,
        obj_start_offset=start_abs_offset,
        container_keys=frozenset(container_keys),
    )
    if wrapped_offset is not None:
        arr_window = _StreamingByteWindow(stream, start_offset=wrapped_offset)
        arr_window.ensure(2)
        return Result.ok(_iter_streaming_json_array(arr_window))

    # Single JSON object (or NDJSON with malformed line 1)
    obj_window = _StreamingByteWindow(stream, start_offset=start_abs_offset)
    try:
        obj_end = _scan_window_value_end(obj_window, 0)
    except ValueError as exc:
        if b"\n" in prefix or b"\n" in obj_window.buf:
            return Result.ok(_iter_ndjson_stream(stream))
        return Result.fail(
            ValidationError(
                code="MALFORMED_JSON_PAYLOAD",
                message=f"Invalid JSON object payload: {exc}",
                remediation_hint="Inspect Bronze file JSON syntax.",
            )
        )

    trailing_pos = obj_window.skip_ws_from(obj_end)
    if trailing_pos < len(obj_window.buf):
        return Result.ok(_iter_ndjson_stream(stream))

    obj_bytes = bytes(obj_window.buf[:obj_end])
    try:
        parsed_obj = json.loads(obj_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        if b"\n" in obj_bytes:
            return Result.ok(_iter_ndjson_stream(stream))
        return Result.fail(
            ValidationError(
                code="MALFORMED_JSON_PAYLOAD",
                message=f"Invalid JSON object payload: {exc}",
                remediation_hint="Inspect Bronze file JSON syntax.",
            )
        )
    return Result.ok(
        iter(
            (
                JsonByteSpan(
                    value=parsed_obj,
                    byte_offset=start_abs_offset,
                    byte_length=len(obj_bytes),
                    raw_bytes=obj_bytes,
                ),
            )
        )
    )


# ---------------------------------------------------------------------------
# Streaming RFC-4180 CSV reader over BinaryIO (BOM-safe, DoS-bounded quotes)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CsvRowSpan:
    """Parsed lowercase-keyed CSV row paired with exact Bronze byte offset and length."""

    mapping: dict[str, object] | None
    byte_offset: int
    byte_length: int
    error: str | None = None


def _has_unclosed_rfc4180_quote(data: bytes | bytearray) -> bool:
    """Determine whether ``data`` ends inside an open RFC-4180 quoted field."""
    in_quotes = False
    at_field_start = True
    i = 0
    n = len(data)
    while i < n:
        b = data[i]
        if in_quotes:
            if b == 0x22:  # '"'
                if i + 1 < n and data[i + 1] == 0x22:
                    i += 2  # escaped ""
                    continue
                in_quotes = False
                at_field_start = False
        elif b == 0x22 and at_field_start:
            in_quotes = True
            at_field_start = False
        elif b in (0x2C, 0x0A, 0x0D):  # ',' or line break
            at_field_start = True
        else:
            at_field_start = False
        i += 1
    return in_quotes


def iter_csv_stream_spans(stream: BinaryIO) -> Result[Iterator[CsvRowSpan], DomainError]:
    """Stream RFC-4180 CSV rows in O(1) RAM with BOM stripping and bounded multiline quotes."""
    if not stream.seekable():
        return Result.fail(
            ValidationError(
                code="NON_SEEKABLE_STREAM",
                message="CSV streaming parser requires a seekable BinaryIO stream.",
                remediation_hint="Spool incoming streams into a seekable file handle before parsing.",
            )
        )
    stream.seek(0)
    header_raw = b""
    is_first_line = True
    while True:
        line = stream.readline()
        if not line:
            return Result.ok(iter(()))
        if is_first_line and line.startswith(_UTF8_BOM):
            line = line[len(_UTF8_BOM) :]
        is_first_line = False
        if line.strip():
            header_raw = line
            break
    try:
        header_text = header_raw.decode("utf-8")
        headers = [h.strip().lower() for h in next(csv.reader(io.StringIO(header_text)))]
    except (UnicodeDecodeError, csv.Error, StopIteration) as exc:
        return Result.fail(
            ValidationError(
                code="MALFORMED_CSV_HEADER",
                message=f"Failed to parse CSV header row: {exc}",
                remediation_hint="Verify Bronze CSV encoding (UTF-8) and header syntax.",
            )
        )

    def _iter() -> Iterator[CsvRowSpan]:
        while True:
            rec_offset = stream.tell()
            first_line = stream.readline()
            if not first_line:
                break
            if not first_line.strip():
                continue
            first_line_end = stream.tell()
            buf = bytearray(first_line)
            continuation_lines = 0
            overflowed = False
            while _has_unclosed_rfc4180_quote(buf):
                if (
                    continuation_lines >= _MAX_CSV_CONTINUATION_LINES
                    or len(buf) >= _MAX_CSV_RECORD_BYTES
                ):
                    overflowed = True
                    break
                cont = stream.readline()
                if not cont:
                    overflowed = True
                    break
                buf.extend(cont)
                continuation_lines += 1

            if overflowed:
                # Rewind to end of first_line so an unclosed quote never swallows subsequent valid rows
                stream.seek(first_line_end)
                yield CsvRowSpan(
                    mapping=None,
                    byte_offset=rec_offset,
                    byte_length=len(first_line),
                    error="Unclosed CSV quote or oversized multiline record.",
                )
                continue

            try:
                decoded = bytes(buf).decode("utf-8")
                values = next(csv.reader(io.StringIO(decoded)))
                mapping: dict[str, object] = {
                    headers[i]: values[i] if i < len(values) else "" for i in range(len(headers))
                }
                yield CsvRowSpan(
                    mapping=mapping,
                    byte_offset=rec_offset,
                    byte_length=len(buf),
                )
            except (UnicodeDecodeError, csv.Error, StopIteration) as exc:
                yield CsvRowSpan(
                    mapping=None,
                    byte_offset=rec_offset,
                    byte_length=len(buf),
                    error=f"Malformed CSV record: {exc}",
                )

    return Result.ok(_iter())


# ---------------------------------------------------------------------------
# True Bounded-RAM XXE/DTD-Safe lxml.etree.iterparse XML Engine
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class XmlRecordSpan:
    """Extracted XML leaf reading fields paired with ancestor context and exact Bronze byte span."""

    fields: dict[str, str]
    parent_fields: dict[str, str]
    byte_offset: int
    byte_length: int
    error: str | None = None


def strip_xml_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _extract_elem_fields(elem: etree._Element) -> dict[str, str]:
    out: dict[str, str] = {}
    for attr_k, attr_v in elem.attrib.items():
        val = str(attr_v).strip()
        if val:
            out[strip_xml_ns(str(attr_k)).lower()] = val
    for child in elem:
        if isinstance(child.tag, str) and len(child) == 0:
            text = (child.text or "").strip()
            if text:
                out[strip_xml_ns(child.tag).lower()] = text
    return out


class _BoundedXmlTeeStream:
    """File-like wrapper passed to lxml.etree.iterparse that keeps a compactable sliding window."""

    def __init__(self, stream: BinaryIO, *, max_window_bytes: int = _MAX_XML_TEE_BYTES) -> None:
        self._stream = stream
        self._max_window_bytes = max_window_bytes
        self.buf = bytearray()
        self.base_offset = 0

    def read(self, size: int = -1) -> bytes:
        chunk = self._stream.read(size)
        if chunk:
            self.buf.extend(chunk)
            if len(self.buf) > self._max_window_bytes:
                overflow = len(self.buf) - self._max_window_bytes
                del self.buf[:overflow]
                self.base_offset += overflow
        return chunk

    def discard_up_to(self, abs_offset: int) -> None:
        drop = abs_offset - self.base_offset
        if drop > 0:
            actual = min(drop, len(self.buf))
            del self.buf[:actual]
            self.base_offset += actual


def _scan_xml_tag_close_gt(buf: bytearray, start_idx: int) -> int:
    """Scan from inside an XML start tag to its closing '>', respecting quoted attributes."""
    i = start_idx
    end_len = len(buf)
    in_quote: int | None = None
    while i < end_len:
        b = buf[i]
        if in_quote is not None:
            if b == in_quote:
                in_quote = None
        elif b in (0x22, 0x27):  # '"' or "'"
            in_quote = b
        elif b == 0x3E:  # '>'
            return i
        i += 1
    return -1


class _StreamingXmlByteSpanLocator:
    """Bounded-RAM XML element byte-span locator over a sliding tee window (skips comments/CDATA)."""

    def __init__(self, tee: _BoundedXmlTeeStream) -> None:
        self._tee = tee
        self._cursor = 0
        self._open_patterns: dict[str, re.Pattern[bytes]] = {}
        self._close_patterns: dict[str, re.Pattern[bytes]] = {}

    @property
    def cursor(self) -> int:
        return self._cursor

    def _open_pattern(self, local_tag: str) -> re.Pattern[bytes]:
        pat = self._open_patterns.get(local_tag)
        if pat is None:
            pat = re.compile(
                rb"<(?:[A-Za-z_][\w.-]*:)?" + re.escape(local_tag.encode("utf-8")) + rb"(?=[\s/>])"
            )
            self._open_patterns[local_tag] = pat
        return pat

    def _close_pattern(self, local_tag: str) -> re.Pattern[bytes]:
        pat = self._close_patterns.get(local_tag)
        if pat is None:
            pat = re.compile(
                rb"</(?:[A-Za-z_][\w.-]*:)?" + re.escape(local_tag.encode("utf-8")) + rb"\s*>"
            )
            self._close_patterns[local_tag] = pat
        return pat

    def _search_outside_comments_cdata(
        self,
        pat: re.Pattern[bytes],
        buf: bytearray,
        start_rel: int,
        end_rel: int | None = None,
    ) -> re.Match[bytes] | None:
        limit = len(buf) if end_rel is None else end_rel
        pos = start_rel
        while pos < limit:
            match = pat.search(buf, pos, limit)
            if match is None:
                return None
            # Check if a comment or CDATA section starts before this match
            comment_pos = buf.find(b"<!--", pos, match.start())
            cdata_pos = buf.find(b"<![CDATA[", pos, match.start())
            if comment_pos != -1 and (cdata_pos == -1 or comment_pos < cdata_pos):
                close_comment = buf.find(b"-->", comment_pos + 4, limit)
                if close_comment == -1:
                    return None
                pos = close_comment + 3
                continue
            if cdata_pos != -1:
                close_cdata = buf.find(b"]]>", cdata_pos + 9, limit)
                if close_cdata == -1:
                    return None
                pos = close_cdata + 3
                continue
            return match
        return None

    def locate_next(self, local_tag: str) -> tuple[int, int]:
        buf = self._tee.buf
        base = self._tee.base_offset
        rel_cursor = max(0, self._cursor - base)
        open_pat = self._open_pattern(local_tag)
        open_match = self._search_outside_comments_cdata(open_pat, buf, rel_cursor)
        if open_match is None:
            return self._cursor, 0

        start_rel = open_match.start()
        gt_rel = _scan_xml_tag_close_gt(buf, open_match.end())
        if gt_rel < 0:
            abs_end = base + len(buf)
            self._cursor = abs_end
            self._tee.discard_up_to(abs_end)
            return base + start_rel, len(buf) - start_rel

        if gt_rel > start_rel and buf[gt_rel - 1] == 0x2F:  # self-closing '/>'
            end_rel = gt_rel + 1
            abs_start = base + start_rel
            abs_end = base + end_rel
            self._cursor = abs_end
            self._tee.discard_up_to(abs_end)
            return abs_start, end_rel - start_rel

        close_pat = self._close_pattern(local_tag)
        depth = 1
        scan_rel = gt_rel + 1
        end_len = len(buf)
        while depth > 0 and scan_rel < end_len:
            next_close = self._search_outside_comments_cdata(close_pat, buf, scan_rel)
            if next_close is None:
                abs_start = base + start_rel
                abs_end = base + end_len
                self._cursor = abs_end
                self._tee.discard_up_to(abs_end)
                return abs_start, end_len - start_rel

            next_open = self._search_outside_comments_cdata(
                open_pat, buf, scan_rel, next_close.start()
            )
            if next_open is not None:
                nested_gt = _scan_xml_tag_close_gt(buf, next_open.end())
                if nested_gt < 0:
                    scan_rel = next_close.end()
                elif buf[nested_gt - 1] != 0x2F:
                    depth += 1
                    scan_rel = nested_gt + 1
                else:
                    scan_rel = nested_gt + 1
                continue

            depth -= 1
            scan_rel = next_close.end()
            if depth == 0:
                abs_start = base + start_rel
                abs_end = base + scan_rel
                self._cursor = abs_end
                self._tee.discard_up_to(abs_end)
                return abs_start, scan_rel - start_rel

        abs_start = base + start_rel
        abs_end = base + scan_rel
        self._cursor = abs_end
        self._tee.discard_up_to(abs_end)
        return abs_start, scan_rel - start_rel


def iter_xml_stream_records(
    stream: BinaryIO,
    *,
    reading_tags: frozenset[str],
    ancestor_context_keys: frozenset[str],
    vendor_label: str,
) -> Result[Iterator[XmlRecordSpan], DomainError]:
    """Stream XML readings via lxml.etree.iterparse with full DTD/XXE rejection & O(1) RAM."""
    if not stream.seekable():
        return Result.fail(
            ValidationError(
                code="NON_SEEKABLE_STREAM",
                message="XML streaming parser requires a seekable BinaryIO stream.",
                remediation_hint="Spool incoming streams into a seekable file handle before parsing.",
            )
        )
    stream.seek(0)
    head_bytes = peek_stream_prefix(stream, 8192)
    if _FORBIDDEN_XML_DECL_RE.search(head_bytes):
        return Result.fail(
            ValidationError(
                code="MALFORMED_XML_PAYLOAD",
                message=f"Rejected {vendor_label} XML containing forbidden DTD/ENTITY declaration.",
                remediation_hint="Remove <!DOCTYPE> and <!ENTITY> declarations from HES XML exports.",
            )
        )

    stream.seek(0)
    tee = _BoundedXmlTeeStream(stream)
    locator = _StreamingXmlByteSpanLocator(tee)
    try:
        context = etree.iterparse(
            tee,
            events=("start", "end"),
            resolve_entities=False,
            no_network=True,
            load_dtd=False,
        )
        # Prime root start event so syntax errors and delayed DTD/DOCTYPE (after >8 KiB comments
        # or in UTF-16) are rejected eagerly before returning the lazy iterator.
        first_event = next(context, None)
    except etree.XMLSyntaxError as exc:
        return Result.fail(
            ValidationError(
                code="MALFORMED_XML_PAYLOAD",
                message=f"Invalid {vendor_label} XML payload: {exc}",
                remediation_hint="Inspect Bronze XML syntax for unclosed or corrupt tags.",
            )
        )

    if first_event is not None:
        docinfo = first_event[1].getroottree().docinfo
        if docinfo.doctype or docinfo.internalDTD is not None or docinfo.externalDTD is not None:
            return Result.fail(
                ValidationError(
                    code="MALFORMED_XML_PAYLOAD",
                    message=f"Rejected {vendor_label} XML containing forbidden DTD/ENTITY declaration.",
                    remediation_hint="Remove <!DOCTYPE> and <!ENTITY> declarations from HES XML exports.",
                )
            )

    def _iter() -> Iterator[XmlRecordSpan]:
        ancestor_stack: list[dict[str, str]] = []
        child_reading_counts: list[int] = []

        def _handle_event(event: str, elem: etree._Element) -> XmlRecordSpan | None:
            if not isinstance(elem.tag, str):
                return None
            local_tag = strip_xml_ns(elem.tag)
            local_lower = local_tag.lower()

            if event == "start":
                inherited: dict[str, str] = dict(ancestor_stack[-1]) if ancestor_stack else {}
                for attr_k, attr_v in elem.attrib.items():
                    key_lower = strip_xml_ns(str(attr_k)).lower()
                    if key_lower in ancestor_context_keys:
                        val = str(attr_v).strip()
                        if val:
                            inherited[key_lower] = val
                ancestor_stack.append(inherited)
                child_reading_counts.append(0)
                return None

            own_fields = _extract_elem_fields(elem)
            has_child_readings = child_reading_counts.pop() > 0 if child_reading_counts else False
            current_context = ancestor_stack.pop() if ancestor_stack else {}

            if (
                ancestor_stack
                and local_lower in ancestor_context_keys
                and len(elem) == 0
                and elem.text
                and elem.text.strip()
            ):
                ancestor_stack[-1][local_lower] = elem.text.strip()

            emitted: XmlRecordSpan | None = None
            if local_lower in reading_tags:
                if child_reading_counts:
                    child_reading_counts[-1] += 1
                if not has_child_readings:
                    byte_offset, byte_length = locator.locate_next(local_tag)
                    emitted = XmlRecordSpan(
                        fields=own_fields,
                        parent_fields=current_context,
                        byte_offset=byte_offset,
                        byte_length=byte_length,
                    )
                # Bounded-RAM DOM cleanup for BOTH leaf and container reading tags
                elem.clear()
                parent = elem.getparent()
                if parent is not None:
                    while elem.getprevious() is not None:
                        del parent[0]
            return emitted

        if first_event is not None:
            res = _handle_event(first_event[0], first_event[1])
            if res is not None:
                yield res
        try:
            for ev, el in context:
                res = _handle_event(ev, el)
                if res is not None:
                    yield res
        except etree.XMLSyntaxError as exc:
            yield XmlRecordSpan(
                fields={},
                parent_fields={},
                byte_offset=locator.cursor,
                byte_length=0,
                error=f"Truncated or malformed {vendor_label} XML stream: {exc}",
            )

    return Result.ok(_iter())


# ---------------------------------------------------------------------------
# Shared DRY Vendor Stream Dispatcher (XML / JSON / NDJSON / CSV)
# ---------------------------------------------------------------------------

VendorRowMapper = Callable[
    [Mapping[str, object], BatchIngestContext, int, int],
    Iterator[RawParsedRow],
]


def dispatch_vendor_stream(
    stream: BinaryIO,
    context: BatchIngestContext,
    *,
    chunk_size: int,
    vendor_label: str,
    xml_reading_tags: frozenset[str],
    xml_ancestor_keys: frozenset[str],
    row_mapper: VendorRowMapper,
) -> Result[Iterator[pa.RecordBatch], DomainError]:
    """Unified bounded-RAM XML/JSON/NDJSON/CSV dispatcher shared across HES vendor parsers."""
    input_err = validate_parse_stream_inputs(stream, chunk_size=chunk_size)
    if input_err is not None:
        return Result.fail(input_err)

    prefix = peek_stream_prefix(stream, 2048).lstrip(b"\xef\xbb\xbf \t\r\n")
    if not prefix:
        return Result.ok(iter(()))

    if prefix.startswith(b"<"):
        xml_res = iter_xml_stream_records(
            stream,
            reading_tags=xml_reading_tags,
            ancestor_context_keys=xml_ancestor_keys,
            vendor_label=vendor_label,
        )
        if xml_res.is_err:
            return Result.fail(xml_res.unwrap_err())

        def _iter_xml() -> Iterator[RawParsedRow]:
            for rec in xml_res.unwrap():
                if rec.error is not None:
                    yield make_malformed_row(
                        context=context,
                        byte_offset=rec.byte_offset,
                        byte_length=rec.byte_length,
                        detail=rec.error,
                    )
                    continue
                merged: dict[str, object] = {**rec.parent_fields, **rec.fields}
                yield from row_mapper(merged, context, rec.byte_offset, rec.byte_length)

        return Result.ok(chunk_rows(_iter_xml(), chunk_size=chunk_size))

    if prefix.startswith((b"[", b"{")):
        json_res = iter_json_stream_spans(stream)
        if json_res.is_err:
            return Result.fail(json_res.unwrap_err())

        def _iter_json() -> Iterator[RawParsedRow]:
            for span in json_res.unwrap():
                if span.decode_error is not None or not isinstance(span.value, Mapping):
                    yield make_malformed_row(
                        context=context,
                        byte_offset=span.byte_offset,
                        byte_length=span.byte_length,
                        detail=span.decode_error or f"{vendor_label} JSON row is not an object.",
                    )
                    continue
                lowered: dict[str, object] = {str(k).lower(): v for k, v in span.value.items()}
                yield from row_mapper(lowered, context, span.byte_offset, span.byte_length)

        return Result.ok(chunk_rows(_iter_json(), chunk_size=chunk_size))

    csv_res = iter_csv_stream_spans(stream)
    if csv_res.is_err:
        return Result.fail(csv_res.unwrap_err())

    def _iter_csv() -> Iterator[RawParsedRow]:
        for span in csv_res.unwrap():
            if span.error is not None or span.mapping is None:
                yield make_malformed_row(
                    context=context,
                    byte_offset=span.byte_offset,
                    byte_length=span.byte_length,
                    detail=span.error or f"Malformed {vendor_label} CSV row.",
                )
                continue
            yield from row_mapper(span.mapping, context, span.byte_offset, span.byte_length)

    return Result.ok(chunk_rows(_iter_csv(), chunk_size=chunk_size))
