"""Pure MeterHesBinding domain model separating AMI routing from pure MeterAsset data."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from energy.entities.models.enums import HesProtocol
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import DomainError, Result, ValidationError, generate_id
from seedwork.validation import normalize_optional_utc


@dataclass(frozen=True)
class MeterHesBinding:
    """Operational AMI routing binding mapping a meter_serial to its Head-End System endpoint."""

    id: str
    meter_serial: str
    hes_vendor: str
    hes_endpoint_key: str
    hes_device_id: str
    protocol: HesProtocol = HesProtocol.REST
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        meter_serial: str,
        hes_vendor: str,
        hes_endpoint_key: str,
        hes_device_id: str,
        protocol: HesProtocol | str = HesProtocol.REST,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        binding_id: str | None = None,
    ) -> Result[MeterHesBinding, DomainError]:
        clean_serial = meter_serial.strip()
        clean_vendor = hes_vendor.strip().lower()
        clean_endpoint = hes_endpoint_key.strip()
        clean_device = hes_device_id.strip()
        if not clean_serial or not clean_vendor or not clean_endpoint or not clean_device:
            return Result.fail(
                ValidationError(
                    code="INVALID_METER_HES_BINDING",
                    message="meter_serial, hes_vendor, hes_endpoint_key, and hes_device_id must be non-empty.",
                    remediation_hint="Provide complete HES routing fields for the meter binding.",
                )
            )
        if isinstance(protocol, HesProtocol):
            resolved_protocol = protocol
        else:
            raw_proto = protocol.strip().upper()
            try:
                resolved_protocol = HesProtocol(raw_proto)
            except ValueError:
                return Result.fail(
                    ValidationError(
                        code="INVALID_HES_PROTOCOL",
                        message=(
                            f"Unsupported HES protocol '{protocol}'. "
                            f"Expected one of: {[p.value for p in HesProtocol]}."
                        ),
                        remediation_hint="Configure protocol as REST, SOAP, SFTP, or KAFKA.",
                    )
                )
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        utc_upd = upd_res.unwrap()
        return Result.ok(
            cls(
                id=(binding_id.strip() if binding_id and binding_id.strip() else None)
                or generate_id(EnergyIdPrefix.METER_HES_BINDING),
                meter_serial=clean_serial,
                hes_vendor=clean_vendor,
                hes_endpoint_key=clean_endpoint,
                hes_device_id=clean_device,
                protocol=resolved_protocol,
                source_connection_id=(
                    source_connection_id.strip()
                    if source_connection_id and source_connection_id.strip()
                    else None
                ),
                source_event_id=(
                    source_event_id.strip() if source_event_id and source_event_id.strip() else None
                ),
                updated_at_utc=utc_upd,
            )
        )
