"""Pure unit tests for IEC 62056-61 DLMS/COSEM OBIS parser and Open-Closed registry."""

from __future__ import annotations

from energy.entities.models import (
    ObisCode,
    ObisMapping,
    ObisMappingRegistry,
    ReadingKind,
)


def test_parse_obis_extracts_standard_groups() -> None:
    result = ObisCode.parse("1-0:1.8.3*255")
    assert result.is_ok
    code = result.unwrap()
    assert code.medium == 1
    assert code.channel == 0
    assert code.measure == 1
    assert code.measure_type == 8
    assert code.tariff_tier == 3
    assert code.billing_period == 255
    assert code.canonical == "1-0:1.8.3*255"


def test_parse_obis_defaults_billing_period_when_omitted() -> None:
    result = ObisCode.parse("1-0:1.8.0")
    assert result.is_ok
    code = result.unwrap()
    assert code.billing_period == 255
    assert code.canonical == "1-0:1.8.0*255"


def test_parse_obis_rejects_malformed_string() -> None:
    result = ObisCode.parse("NOT-AN-OBIS")
    assert result.is_err
    err = result.unwrap_err()
    assert err.code == "INVALID_OBIS_CODE"
    assert err.remediation_hint != ""


def test_parse_obis_rejects_out_of_byte_range_group() -> None:
    result = ObisCode.parse("1-0:256.8.0*255")
    assert result.is_err
    assert result.unwrap_err().code == "INVALID_OBIS_CODE"


def test_registry_resolves_zonos_tou_active_import_tiers() -> None:
    registry = ObisMappingRegistry.with_defaults()
    for tier in range(9):
        resolved = registry.resolve(f"1-0:1.8.{tier}*255")
        assert resolved.is_ok
        mapping = resolved.unwrap()
        assert mapping.reading_kind is ReadingKind.ACTIVE_ENERGY_IMPORT
        assert mapping.unit == "kWh"
        assert mapping.tariff_tier == tier


def test_registry_resolves_apparent_energy_max_demand() -> None:
    registry = ObisMappingRegistry.with_defaults()

    kvah = registry.resolve("1-0:9.8.0*255").unwrap()
    assert kvah.reading_kind is ReadingKind.APPARENT_ENERGY_IMPORT
    assert kvah.unit == "kVAh"

    kw_md = registry.resolve("1-0:1.6.1*255").unwrap()
    assert kw_md.reading_kind is ReadingKind.MAX_DEMAND_ACTIVE
    assert kw_md.unit == "kW"
    assert kw_md.tariff_tier == 1

    kva_md = registry.resolve("1-0:9.6.2*255").unwrap()
    assert kva_md.reading_kind is ReadingKind.MAX_DEMAND_APPARENT
    assert kva_md.unit == "kVA"
    assert kva_md.tariff_tier == 2


def test_registry_resolves_auxiliary_obis_registers() -> None:
    registry = ObisMappingRegistry.with_defaults()

    assert (
        registry.resolve("1-0:2.8.0*255").unwrap().reading_kind is ReadingKind.ACTIVE_ENERGY_EXPORT
    )
    assert registry.resolve("1-0:32.7.0*255").unwrap().reading_kind is ReadingKind.VOLTAGE_AVG
    assert registry.resolve("1-0:13.0.0*255").unwrap().reading_kind is ReadingKind.POWER_FACTOR
    assert (
        registry.resolve("0-0:94.91.13*255").unwrap().reading_kind is ReadingKind.POWER_ON_DURATION
    )
    assert (
        registry.resolve("1-0:5.8.0*255").unwrap().reading_kind is ReadingKind.REACTIVE_ENERGY_Q1_Q4
    )


def test_registry_fails_with_hint_on_unmapped_obis() -> None:
    registry = ObisMappingRegistry.with_defaults()
    res = registry.resolve("255-255:99.99.99*255")
    assert res.is_err
    err = res.unwrap_err()
    assert err.code == "UNSUPPORTED_UNIT_OR_OBIS"
    assert err.remediation_hint != ""


def test_registry_supports_open_closed_custom_obis_registration() -> None:
    registry = ObisMappingRegistry.with_defaults()
    custom = ObisMapping(
        obis_code="0-0:96.15.0*255",
        reading_kind=ReadingKind.VENDOR_DIAGNOSTIC,
        unit="1",
        tariff_tier=0,
        description="Custom utility tamper counter",
    )
    reg_res = registry.register(custom)
    assert reg_res.is_ok
    resolved = registry.resolve("0-0:96.15.0*255")
    assert resolved.is_ok
    assert resolved.unwrap() == custom


def test_registry_rejects_invalid_custom_obis_registration() -> None:
    registry = ObisMappingRegistry.with_defaults()
    bad = ObisMapping(
        obis_code="BAD-CODE",
        reading_kind=ReadingKind.VENDOR_DIAGNOSTIC,
        unit="1",
        tariff_tier=0,
        description="Invalid",
    )
    assert registry.register(bad).is_err
