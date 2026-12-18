"""XXE-safe streaming XML/JSON/NDJSON/CSV wire parser for Zonos HES exports."""

from __future__ import annotations

from connectors.contracts import WirePayloadParserPort
from connectors.runtime.xml_parser import GenericMultiFormatWireParser
from seedwork import DomainError, Result

_ZONOS_XML_RECORD_TAGS: frozenset[str] = frozenset({"reading", "interval", "telemetry"})
_ZONOS_XML_ANCESTOR_KEYS: frozenset[str] = frozenset(
    {
        "deviceid",
        "meter_serial",
        "serial_number",
        "service_point_id",
        "obis",
    }
)


def build_parser() -> Result[WirePayloadParserPort, DomainError]:
    """Factory referenced by ``connectors.zonos.manifest``."""
    return Result.ok(
        GenericMultiFormatWireParser(
            vendor="zonos",
            xml_record_tags=_ZONOS_XML_RECORD_TAGS,
            xml_ancestor_keys=_ZONOS_XML_ANCESTOR_KEYS,
        )
    )


__all__ = ["build_parser"]
