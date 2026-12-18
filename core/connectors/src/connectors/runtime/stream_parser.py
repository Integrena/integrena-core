"""Pure-stdlib streaming JSON, NDJSON, and CSV wire-record parser (zero lxml/pyarrow imports)."""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Iterator, Mapping
from typing import BinaryIO

from connectors.contracts import WireParsedRecord
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError

_UTF8_BOM = b"\xef\xbb\xbf"
_UTF16_LE_XML_PREFIX = b"\xff\xfe<\x00"
_UTF16_BE_XML_PREFIX = b"\xfe\xff\x00<"
_MAX_STREAM_BYTES = 64 * 1024 * 1024
_MAX_JSON_DEPTH = 64


def coerce_json_dict(raw: Mapping[str, object]) -> Result[JsonDict, DomainError]:
    """Coerce a raw parsed mapping into a strict ``JsonDict`` with bounded nesting depth."""
    out: JsonDict = {}
    for k, v in raw.items():
        key = str(k).strip()
        if not key:
            continue
        val_res = _coerce_json_value(v, depth=1)
        if val_res.is_err:
            return Result.fail(val_res.unwrap_err())
        out[key] = val_res.unwrap()
    return Result.ok(out)


def _coerce_json_value(val: object, *, depth: int) -> Result[JsonValue, DomainError]:
    if depth > _MAX_JSON_DEPTH:
        return Result.fail(
            ValidationError(
                code="JSON_DEPTH_EXCEEDED",
                message=f"JSON nesting depth exceeds safety ceiling ({_MAX_JSON_DEPTH}).",
                remediation_hint="Flatten deeply nested wire payloads before ingestion.",
            )
        )
    if val is None or isinstance(val, (str, int, float, bool)):
        return Result.ok(val)
    if isinstance(val, dict):
        nested_dict: dict[str, JsonValue] = {}
        for k, v in val.items():
            sub_res = _coerce_json_value(v, depth=depth + 1)
            if sub_res.is_err:
                return Result.fail(sub_res.unwrap_err())
            nested_dict[str(k)] = sub_res.unwrap()
        return Result.ok(nested_dict)
    if isinstance(val, (list, tuple)):
        nested_list: list[JsonValue] = []
        for item in val:
            sub_res = _coerce_json_value(item, depth=depth + 1)
            if sub_res.is_err:
                return Result.fail(sub_res.unwrap_err())
            nested_list.append(sub_res.unwrap())
        return Result.ok(nested_list)
    return Result.ok(str(val))


def sniff_stream_format(
    stream: BinaryIO, *, format_hint: str | None = None
) -> Result[str, DomainError]:
    """Inspect ``format_hint`` or stream leading bytes to classify ``xml``, ``json``, ``ndjson``, or ``csv``."""
    if not stream.seekable():
        return Result.fail(
            ValidationError(
                code="NON_SEEKABLE_STREAM",
                message="Wire payload parser requires a seekable BinaryIO stream.",
                remediation_hint="Spool streaming inputs into a seekable buffer before parsing.",
            )
        )
    if format_hint and format_hint.strip():
        clean = format_hint.strip().lower()
        if clean in ("xml", "json", "ndjson", "csv"):
            return Result.ok(clean)
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_PAYLOAD_FORMAT",
                message=f"Unsupported wire format hint '{clean}'.",
                remediation_hint="Use one of: xml, json, ndjson, csv.",
            )
        )
    start_pos = stream.tell()
    peek = stream.read(4096)
    stream.seek(start_pos)
    if peek.startswith((_UTF16_LE_XML_PREFIX, _UTF16_BE_XML_PREFIX)):
        return Result.ok("xml")
    stripped = peek.removeprefix(_UTF8_BOM).lstrip()
    if not stripped:
        return Result.ok("json")
    if stripped.startswith(b"<"):
        return Result.ok("xml")
    if stripped.startswith(b"["):
        return Result.ok("json")
    if stripped.startswith(b"{"):
        lines = stripped.splitlines()
        if len(lines) > 1:
            try:
                json.loads(lines[0].decode("utf-8"))
                return Result.ok("ndjson")
            except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
                return Result.ok("json")
        return Result.ok("json")
    return Result.ok("csv")


def iter_ndjson_records(stream: BinaryIO) -> Result[Iterator[WireParsedRecord], DomainError]:
    """Parse UTF-8 NDJSON lines into ``WireParsedRecord`` items without whole-buffer string copy."""
    start_pos = stream.tell()
    raw_bytes = stream.read(_MAX_STREAM_BYTES + 1)
    if len(raw_bytes) > _MAX_STREAM_BYTES:
        return Result.fail(
            ValidationError(
                code="PAYLOAD_TOO_LARGE",
                message=f"NDJSON stream exceeds {_MAX_STREAM_BYTES} byte safety ceiling.",
                remediation_hint="Split large exports into bounded chunks before parsing.",
            )
        )
    if not raw_bytes.removeprefix(_UTF8_BOM).strip():
        return Result.ok(iter(()))

    records: list[WireParsedRecord] = []
    offset = start_pos
    idx = 0
    for line in raw_bytes.splitlines(keepends=True):
        stripped = line.removeprefix(_UTF8_BOM).strip()
        if not stripped:
            offset += len(line)
            continue
        try:
            parsed: object = json.loads(stripped.decode("utf-8", errors="strict"))
        except RecursionError:
            return Result.fail(
                ValidationError(
                    code="JSON_DEPTH_EXCEEDED",
                    message=f"NDJSON record at offset {offset} exceeds JSON nesting safety ceiling.",
                    remediation_hint="Flatten deeply nested wire payloads before ingestion.",
                )
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_NDJSON_RECORD",
                    message=f"Failed to decode NDJSON record at offset {offset}: {exc}",
                    remediation_hint="Inspect malformed NDJSON export lines.",
                )
            )
        if isinstance(parsed, dict):
            fields_res = coerce_json_dict(parsed)
            if fields_res.is_err:
                return Result.fail(fields_res.unwrap_err())
            records.append(
                WireParsedRecord(
                    record_index=idx,
                    fields=fields_res.unwrap(),
                    byte_offset=offset,
                    byte_length=len(line),
                )
            )
            idx += 1
        offset += len(line)
    return Result.ok(iter(records))


def iter_json_records(
    stream: BinaryIO,
    *,
    record_container_keys: tuple[str, ...] = ("records", "readings", "intervals", "data", "items"),
) -> Result[Iterator[WireParsedRecord], DomainError]:
    """Parse UTF-8 JSON (array or envelope) into ``WireParsedRecord`` items."""
    start_pos = stream.tell()
    raw_bytes = stream.read(_MAX_STREAM_BYTES + 1)
    if len(raw_bytes) > _MAX_STREAM_BYTES:
        return Result.fail(
            ValidationError(
                code="PAYLOAD_TOO_LARGE",
                message=f"JSON stream exceeds {_MAX_STREAM_BYTES} byte safety ceiling.",
                remediation_hint="Split large exports into bounded chunks before parsing.",
            )
        )
    if not raw_bytes.removeprefix(_UTF8_BOM).strip():
        return Result.ok(iter(()))

    try:
        text = raw_bytes.removeprefix(_UTF8_BOM).decode("utf-8", errors="strict").strip()
    except UnicodeDecodeError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_UTF8_PAYLOAD",
                message=f"JSON payload is not valid UTF-8: {exc}",
                remediation_hint="Encode JSON exports as valid UTF-8.",
            )
        )

    try:
        doc: object = json.loads(text)
    except RecursionError:
        return Result.fail(
            ValidationError(
                code="JSON_DEPTH_EXCEEDED",
                message=f"JSON nesting depth exceeds safety ceiling ({_MAX_JSON_DEPTH}).",
                remediation_hint="Flatten deeply nested wire payloads before ingestion.",
            )
        )
    except json.JSONDecodeError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_JSON_PAYLOAD",
                message=f"Failed to decode JSON payload: {exc}",
                remediation_hint="Verify the payload is valid UTF-8 JSON.",
            )
        )

    items: list[object]
    if isinstance(doc, list):
        items = doc
    elif isinstance(doc, dict):
        found: list[object] | None = None
        for key in record_container_keys:
            candidate = doc.get(key)
            if isinstance(candidate, list):
                found = candidate
                break
        items = found if found is not None else [doc]
    else:
        return Result.fail(
            ValidationError(
                code="UNEXPECTED_JSON_ROOT",
                message=f"Expected JSON object or array, got {type(doc).__name__}.",
                remediation_hint="Wrap scalar records in a JSON object or array.",
            )
        )

    records: list[WireParsedRecord] = []
    for idx, item in enumerate(items):
        if isinstance(item, dict):
            fields_res = coerce_json_dict(item)
            if fields_res.is_err:
                return Result.fail(fields_res.unwrap_err())
            records.append(
                WireParsedRecord(
                    record_index=idx,
                    fields=fields_res.unwrap(),
                    byte_offset=start_pos,
                    byte_length=len(raw_bytes),
                )
            )
    return Result.ok(iter(records))


def iter_csv_records(stream: BinaryIO) -> Result[Iterator[WireParsedRecord], DomainError]:
    """Stream UTF-8 CSV rows into ``WireParsedRecord`` items."""
    start_pos = stream.tell()
    raw_bytes = stream.read(_MAX_STREAM_BYTES + 1)
    if len(raw_bytes) > _MAX_STREAM_BYTES:
        return Result.fail(
            ValidationError(
                code="PAYLOAD_TOO_LARGE",
                message=f"CSV stream exceeds {_MAX_STREAM_BYTES} byte safety ceiling.",
                remediation_hint="Split large CSV exports into bounded chunks.",
            )
        )
    if not raw_bytes.removeprefix(_UTF8_BOM).strip():
        return Result.ok(iter(()))
    try:
        text = raw_bytes.removeprefix(_UTF8_BOM).decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_UTF8_PAYLOAD",
                message=f"CSV payload is not valid UTF-8: {exc}",
                remediation_hint="Encode CSV exports as valid UTF-8.",
            )
        )
    reader = csv.DictReader(io.StringIO(text))
    records: list[WireParsedRecord] = []
    for idx, row in enumerate(reader):
        cleaned: JsonDict = {}
        for k, v in row.items():
            if k is None:
                continue
            key = k.strip()
            if key:
                cleaned[key] = v.strip() if isinstance(v, str) else v
        if cleaned:
            records.append(
                WireParsedRecord(
                    record_index=idx,
                    fields=cleaned,
                    byte_offset=start_pos,
                    byte_length=len(raw_bytes),
                )
            )
    return Result.ok(iter(records))


__all__ = [
    "coerce_json_dict",
    "iter_csv_records",
    "iter_json_records",
    "iter_ndjson_records",
    "sniff_stream_format",
]
