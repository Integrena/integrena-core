"""Streaming parser for Landis+Gyr Gridstream / MultiSpeak AMI exports (XML, JSON/NDJSON, CSV)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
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

LANDIS_QUALITY_FLAGS: dict[str, QualityFlag] = {
    "VALID": QualityFlag.VALIDATED,
    "VALIDATED": QualityFlag.VALIDATED,
    "OK": QualityFlag.VALIDATED,
    "ESTIMATED": QualityFlag.ESTIMATED,
    "EST": QualityFlag.ESTIMATED,
    "POWER_FAIL": QualityFlag.POWER_FAIL_PARTIAL,
    "POWER_DOWN": QualityFlag.POWER_FAIL_PARTIAL,
    "RAW": QualityFlag.RAW_UNVALIDATED,
}

_XML_READING_TAGS = frozenset({"meterreading", "intervalreading", "reading"})
_XML_ANCESTOR_KEYS = frozenset(
    {"meterid", "meterserial", "meter_serial", "serialnumber", "meterno", "servicepointid", "spid"}
)


class LandisGyrParser:
    """Streaming BinaryIO parser for Landis+Gyr JSON, NDJSON, CSV, and nested MultiSpeak XML."""

    @property
    def vendor_key(self) -> str:
        return HesVendor.LANDIS_GYR.value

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
            vendor_label="Landis+Gyr",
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
                    "meter_serial",
                    "meter_serial_number",
                    "meter_id",
                    "meterid",
                    "meterserial",
                    "serial_number",
                    "serialnumber",
                    "meterno",
                )
            )
            or context.default_meter_serial
        )
        service_point_id = coerce_optional_str(
            first_present(payload, "service_point_id", "servicepointid", "spid")
        )
        raw_ts = coerce_optional_str(
            first_present(
                payload,
                "timestamp",
                "reading_timestamp",
                "readingtimestamp",
                "interval_end_utc",
                "intervalend",
                "endtime",
                "measured_at",
            )
        )
        raw_captured = coerce_optional_str(first_present(payload, "captured_at", "capturedat"))
        interval_minutes = coerce_optional_int(
            first_present(payload, "interval_minutes", "intervalminutes")
        )
        voltage_v = coerce_optional_float(
            first_present(payload, "voltage_avg", "voltageavg", "voltage_v", "voltage")
        )
        quality_flag = map_vendor_quality(
            first_present(payload, "quality", "quality_flag", "qualityflag", "status"),
            LANDIS_QUALITY_FLAGS,
            missing_default=QualityFlag.VALIDATED,
        )
        rev = coerce_optional_int(first_present(payload, "revision"))
        sw = coerce_optional_int(first_present(payload, "status_word", "statusword"))
        profile_type = resolve_profile_type(
            first_present(payload, "profile_type", "profiletype"),
            context.default_profile_type,
        )
        explicit_obis = coerce_optional_str(
            first_present(payload, "obis_code", "obiscode", "register_id", "registerid")
        )
        unit = coerce_optional_str(first_present(payload, "unit", "uom")) or "kWh"
        delivered = coerce_optional_str(
            first_present(payload, "kwh_delivered", "kwhdelivered", "value", "readingvalue")
        )
        received = coerce_optional_str(first_present(payload, "kwh_received", "kwhreceived"))

        yield from emit_dual_channel_rows(
            meter_serial=meter_serial,
            service_point_id=service_point_id,
            profile_type=profile_type,
            explicit_obis=explicit_obis,
            raw_captured_at=raw_captured if raw_captured is not None else raw_ts,
            raw_measured_at=raw_ts,
            interval_minutes=default_interval_minutes_for_profile(interval_minutes, profile_type),
            delivered_raw=delivered,
            received_raw=received,
            unit=unit,
            revision=rev if rev is not None else 0,
            status_word=sw if sw is not None else 0,
            voltage_v=voltage_v,
            quality_flag=quality_flag,
            byte_offset=byte_offset,
            byte_length=byte_length,
            vendor_label="Landis+Gyr",
        )
