"""Streaming parser for Siemens EnergyIP AMI exports (EnergyIP XML, JSON/NDJSON, and CSV)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from decimal import Decimal, InvalidOperation
from typing import BinaryIO

import pyarrow as pa

from energy.entities.models import (
    HesVendor,
    QualityFlag,
)
from energy.logic.vee.ports.storage import BatchIngestContext
from energy.normalizers.parsers._batch_builder import (
    RawParsedRow,
    coerce_optional_float,
    coerce_optional_int,
    coerce_optional_str,
    default_interval_minutes_for_profile,
    dispatch_vendor_stream,
    emit_dual_channel_rows,
    first_present,
    map_vendor_quality,
    resolve_profile_type,
)
from seedwork import DomainError, Result

SIEMENS_QUALITY_FLAGS: dict[str, QualityFlag] = {
    "VALID": QualityFlag.VALIDATED,
    "OK": QualityFlag.VALIDATED,
    "VALIDATED": QualityFlag.VALIDATED,
    "ESTIMATED": QualityFlag.ESTIMATED,
    "SUSPECT": QualityFlag.ESTIMATED,
    "EST": QualityFlag.ESTIMATED,
    "MISSING": QualityFlag.POWER_FAIL_PARTIAL,
    "POWER_FAIL": QualityFlag.POWER_FAIL_PARTIAL,
}

_XML_READING_TAGS = frozenset({"intervalreading", "meterreading", "reading"})
_XML_ANCESTOR_KEYS = frozenset(
    {
        "meteridentifier",
        "meter_identifier",
        "meterid",
        "meterserial",
        "servicepointid",
        "premiseid",
    }
)


def _wh_to_kwh_str(raw_wh: object) -> str | None:
    text = coerce_optional_str(raw_wh)
    if text is None:
        return None
    try:
        dec = Decimal(text)
    except InvalidOperation:
        return text
    if not dec.is_finite():
        return text
    scaled = dec / Decimal("1000")
    formatted = format(scaled, "f")
    if "." in formatted:
        formatted = formatted.rstrip("0").rstrip(".")
        if not formatted or formatted == "-0":
            return "0"
    return formatted


class SiemensEnergyIpParser:
    """Streaming BinaryIO parser for Siemens EnergyIP XML, JSON/NDJSON, and CSV exports."""

    @property
    def vendor_key(self) -> str:
        return HesVendor.SIEMENS.value

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]:
        return dispatch_vendor_stream(
            stream,
            context,
            chunk_size=chunk_size,
            vendor_label="Siemens EnergyIP",
            xml_reading_tags=_XML_READING_TAGS,
            xml_ancestor_keys=_XML_ANCESTOR_KEYS,
            row_mapper=self._map_row,
        )

    def _map_row(
        self,
        payload: Mapping[str, object],
        context: BatchIngestContext,
        byte_offset: int,
        byte_length: int,
    ) -> Iterator[RawParsedRow]:
        meter_serial = (
            coerce_optional_str(
                first_present(
                    payload,
                    "meter_identifier",
                    "meteridentifier",
                    "meter_id",
                    "meterid",
                    "meter_serial",
                    "meterserial",
                )
            )
            or context.default_meter_serial
        )
        service_point_id = coerce_optional_str(
            first_present(payload, "service_point_id", "servicepointid", "premise_id", "premiseid")
        )
        raw_ts = coerce_optional_str(
            first_present(
                payload,
                "interval_end",
                "intervalend",
                "reading_timestamp",
                "timestamp",
            )
        )
        raw_captured = coerce_optional_str(first_present(payload, "captured_at", "capturedat"))
        interval_minutes = coerce_optional_int(
            first_present(
                payload,
                "interval_length_minutes",
                "intervallengthminutes",
                "interval_minutes",
                "intervalminutes",
            )
        )
        voltage_v = coerce_optional_float(
            first_present(payload, "voltage_avg", "voltageavg", "voltage_v", "voltage")
        )
        quality_flag = map_vendor_quality(
            first_present(payload, "status", "validation_status", "validationstatus"),
            SIEMENS_QUALITY_FLAGS,
            missing_default=QualityFlag.VALIDATED,
        )
        rev = coerce_optional_int(first_present(payload, "revision"))
        sw = coerce_optional_int(first_present(payload, "status_word", "statusword"))
        profile_type = resolve_profile_type(
            first_present(payload, "profile_type", "profiletype"),
            context.default_profile_type,
        )
        explicit_obis = coerce_optional_str(first_present(payload, "obis_code", "obiscode"))
        explicit_unit = coerce_optional_str(first_present(payload, "unit", "uom"))

        # Preserve valid 0.0 kWh and respect explicit unit="Wh" on generic "value" fields
        unit = "kWh"
        kwh_del = coerce_optional_str(
            first_present(payload, "delivered_kwh", "deliveredkwh", "kwh_delivered")
        )
        if kwh_del is None:
            generic_val = first_present(payload, "value")
            if generic_val is not None:
                if explicit_unit is not None and explicit_unit.lower() == "wh":
                    kwh_del = _wh_to_kwh_str(generic_val)
                    unit = "kWh"
                else:
                    kwh_del = coerce_optional_str(generic_val)
                    unit = explicit_unit or "kWh"
        if kwh_del is None:
            wh_del = first_present(payload, "import_wh", "importwh")
            if wh_del is not None:
                kwh_del = _wh_to_kwh_str(wh_del)
                unit = "kWh"

        kwh_rec = coerce_optional_str(
            first_present(payload, "received_kwh", "receivedkwh", "kwh_received")
        )
        if kwh_rec is None:
            wh_rec = first_present(payload, "export_wh", "exportwh")
            if wh_rec is not None:
                kwh_rec = _wh_to_kwh_str(wh_rec)

        yield from emit_dual_channel_rows(
            meter_serial=meter_serial,
            service_point_id=service_point_id,
            profile_type=profile_type,
            explicit_obis=explicit_obis,
            raw_captured_at=raw_captured if raw_captured is not None else raw_ts,
            raw_measured_at=raw_ts,
            interval_minutes=default_interval_minutes_for_profile(interval_minutes, profile_type),
            delivered_raw=kwh_del,
            received_raw=kwh_rec,
            unit=unit,
            revision=rev if rev is not None else 0,
            status_word=sw if sw is not None else 0,
            voltage_v=voltage_v,
            quality_flag=quality_flag,
            byte_offset=byte_offset,
            byte_length=byte_length,
            vendor_label="Siemens EnergyIP",
        )
