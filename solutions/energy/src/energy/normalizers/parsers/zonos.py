"""Streaming DLMS/COSEM OBIS JSON parser for ZONOS HES profile exports (UTF-8 byte-accurate)."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from typing import BinaryIO

import pyarrow as pa

from energy.entities.models import (
    HesVendor,
    QualityFlag,
)
from energy.logic.vee.ports.storage import BatchIngestContext
from energy.normalizers.parsers._batch_builder import (
    JsonByteSpan,
    RawParsedRow,
    chunk_rows,
    coerce_optional_int,
    coerce_optional_str,
    find_direct_object_field_bytes,
    first_present,
    iter_json_array_byte_spans,
    iter_json_stream_spans,
    make_malformed_row,
    resolve_profile_type,
    validate_parse_stream_inputs,
)
from seedwork import DomainError, Result

_ZONOS_POWER_FAIL_MASK = 0x08


def _extract_meter_serial(record: Mapping[str, object], default_serial: str | None) -> str | None:
    tags = record.get("tags")
    if isinstance(tags, Mapping):
        candidate = coerce_optional_str(
            first_present(tags, "meterSerial", "meter_serial", "meterId", "serialNumber")
        )
        if candidate is not None:
            return candidate
    candidate = coerce_optional_str(
        first_present(record, "meterSerial", "meter_serial", "meterId", "serialNumber")
    )
    return candidate if candidate is not None else default_serial


def _extract_service_point_id(record: Mapping[str, object]) -> str | None:
    tags = record.get("tags")
    if isinstance(tags, Mapping):
        candidate = coerce_optional_str(
            first_present(tags, "servicePointId", "service_point_id", "spid")
        )
        if candidate is not None:
            return candidate
    return coerce_optional_str(first_present(record, "servicePointId", "service_point_id", "spid"))


def _quality_from_status_word(status_word: int) -> str:
    if status_word & _ZONOS_POWER_FAIL_MASK:
        return QualityFlag.POWER_FAIL_PARTIAL.value
    return QualityFlag.VALIDATED.value


class ZonosProfileParser:
    """Streaming parser for ZONOS DBRead profile JSON payloads (DLMS/COSEM OBIS registers).

    Handles multi-envelope payloads with multi-byte UTF-8 using structural byte-offset scanning,
    preserves zero-valued metadata (readingReason=0, dataSource=0, value=0.0), and preserves
    dual capturedAt/measuredAt timestamps for Max Demand registers.
    """

    @property
    def vendor_key(self) -> str:
        return HesVendor.ZONOS.value

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]:
        input_err = validate_parse_stream_inputs(stream, chunk_size=chunk_size)
        if input_err is not None:
            return Result.fail(input_err)
        spans_res = iter_json_stream_spans(stream, container_keys=())
        if spans_res.is_err:
            return Result.fail(spans_res.unwrap_err())
        return Result.ok(
            chunk_rows(
                self._iter_rows(spans_res.unwrap(), context),
                chunk_size=chunk_size,
            )
        )

    def _iter_rows(
        self,
        top_spans: Iterator[JsonByteSpan],
        context: BatchIngestContext,
    ) -> Iterator[RawParsedRow]:
        for span in top_spans:
            if span.decode_error is not None:
                yield make_malformed_row(
                    context=context,
                    byte_offset=span.byte_offset,
                    byte_length=span.byte_length,
                    detail=span.decode_error,
                )
                continue
            item = span.value
            if not isinstance(item, Mapping):
                yield make_malformed_row(
                    context=context,
                    byte_offset=span.byte_offset,
                    byte_length=span.byte_length,
                    detail="Top-level ZONOS entry is not a JSON object.",
                )
                continue

            if "meteredValues" not in item and ("success" in item or "value" in item):
                if item.get("success") is False:
                    yield make_malformed_row(
                        context=context,
                        byte_offset=span.byte_offset,
                        byte_length=span.byte_length,
                        detail="ZONOS envelope reported success=false.",
                    )
                    continue
                records_raw = item.get("value")
                if not isinstance(records_raw, list):
                    yield make_malformed_row(
                        context=context,
                        byte_offset=span.byte_offset,
                        byte_length=span.byte_length,
                        detail="ZONOS envelope missing 'value' billing record list.",
                    )
                    continue

                # Structurally locate direct "value" array inside THIS envelope's raw UTF-8 bytes
                value_field_span = find_direct_object_field_bytes(span.raw_bytes, "value")
                if value_field_span is not None and span.raw_bytes[value_field_span[0]] == 0x5B:
                    try:
                        for rec_span in iter_json_array_byte_spans(
                            span.raw_bytes,
                            array_start=value_field_span[0],
                            base_offset=span.byte_offset,
                            array_end=value_field_span[1],
                        ):
                            yield from self._expand_billing_record(rec_span, context)
                    except (ValueError, json.JSONDecodeError) as exc:
                        yield make_malformed_row(
                            context=context,
                            byte_offset=span.byte_offset,
                            byte_length=span.byte_length,
                            detail=f"Malformed ZONOS 'value' array: {exc}",
                        )
                else:
                    for rec in records_raw:
                        fallback_span = JsonByteSpan(
                            value=rec,
                            byte_offset=span.byte_offset,
                            byte_length=span.byte_length,
                        )
                        yield from self._expand_billing_record(fallback_span, context)
            else:
                yield from self._expand_billing_record(span, context)

    def _expand_billing_record(
        self,
        rec_span: JsonByteSpan,
        context: BatchIngestContext,
    ) -> Iterator[RawParsedRow]:
        record = rec_span.value
        if not isinstance(record, Mapping):
            yield make_malformed_row(
                context=context,
                byte_offset=rec_span.byte_offset,
                byte_length=rec_span.byte_length,
                detail="ZONOS billing record is not a JSON object.",
            )
            return

        meter_serial = _extract_meter_serial(record, context.default_meter_serial)
        service_point_id = _extract_service_point_id(record)
        captured_at = coerce_optional_str(first_present(record, "capturedAt", "captured_at"))
        revision = coerce_optional_int(first_present(record, "revision"))
        status_word = coerce_optional_int(first_present(record, "statusWord", "status_word"))
        reading_reason = coerce_optional_int(
            first_present(record, "readingReason", "reading_reason")
        )
        data_source = coerce_optional_int(first_present(record, "dataSource", "data_source"))
        interval_minutes = coerce_optional_int(
            first_present(record, "intervalMinutes", "interval_minutes")
        )
        profile_type = resolve_profile_type(
            first_present(record, "profileType", "profile_type"),
            context.default_profile_type,
        )

        metered_values = record.get("meteredValues")
        if not isinstance(metered_values, list) or len(metered_values) == 0:
            yield make_malformed_row(
                context=context,
                byte_offset=rec_span.byte_offset,
                byte_length=rec_span.byte_length,
                detail="ZONOS billing record has missing or empty 'meteredValues' list.",
                meter_serial=meter_serial,
                raw_captured_at=captured_at,
            )
            return

        effective_revision = revision if revision is not None else 0
        effective_status = status_word if status_word is not None else 0
        quality_flag = _quality_from_status_word(effective_status)

        for mv in metered_values:
            if not isinstance(mv, Mapping):
                yield make_malformed_row(
                    context=context,
                    byte_offset=rec_span.byte_offset,
                    byte_length=rec_span.byte_length,
                    detail="ZONOS meteredValue entry is not a JSON object.",
                    meter_serial=meter_serial,
                    raw_captured_at=captured_at,
                )
                continue

            register_id = coerce_optional_str(first_present(mv, "registerId", "obis_code"))
            raw_value = coerce_optional_str(first_present(mv, "value"))
            unit = coerce_optional_str(first_present(mv, "unit"))
            measured_at = coerce_optional_str(first_present(mv, "measuredAt", "measured_at"))
            if measured_at is None:
                measured_at = captured_at

            yield RawParsedRow(
                meter_serial=meter_serial,
                service_point_id=service_point_id,
                profile_type=profile_type,
                obis_code=register_id,
                raw_captured_at=captured_at if captured_at is not None else measured_at,
                raw_measured_at=measured_at,
                interval_minutes=interval_minutes,
                raw_value=raw_value,
                unit=unit,
                revision=effective_revision,
                status_word=effective_status,
                reading_reason=reading_reason,
                data_source=data_source,
                voltage_v=None,
                vendor_quality_flag=quality_flag,
                raw_byte_offset=rec_span.byte_offset,
                raw_byte_length=rec_span.byte_length,
            )
