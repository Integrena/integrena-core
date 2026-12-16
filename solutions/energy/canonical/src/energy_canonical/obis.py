"""IEC 62056-61 (DLMS/COSEM) OBIS code parser and Open-Closed semantic mapping registry."""

from __future__ import annotations

import re
from dataclasses import dataclass

from energy_canonical import (
    QuarantineReasonCode,
    ReadingKind,
)
from seedwork import DomainError, Result, ValidationError

_OBIS_PATTERN = re.compile(
    r"^(?P<a>\d{1,3})-(?P<b>\d{1,3}):(?P<c>\d{1,3})\.(?P<d>\d{1,3})\.(?P<e>\d{1,3})(?:\*(?P<f>\d{1,3}))?$"
)


@dataclass(frozen=True)
class ObisCode:
    """Validated IEC 62056-61 6-group OBIS identifier (A-B:C.D.E*F)."""

    medium: int
    channel: int
    measure: int
    measure_type: int
    tariff_tier: int
    billing_period: int

    @property
    def canonical(self) -> str:
        return (
            f"{self.medium}-{self.channel}:"
            f"{self.measure}.{self.measure_type}.{self.tariff_tier}*{self.billing_period}"
        )

    @classmethod
    def parse(cls, raw: str) -> Result[ObisCode, DomainError]:
        match = _OBIS_PATTERN.match(raw.strip())
        if not match:
            return Result.fail(
                ValidationError(
                    code="INVALID_OBIS_CODE",
                    message=f"Malformed OBIS code '{raw}'.",
                    remediation_hint=(
                        "Provide a valid IEC 62056-61 OBIS code in format A-B:C.D.E*F "
                        "(e.g. 1-0:1.8.0*255)."
                    ),
                )
            )
        groups = (
            int(match.group("a")),
            int(match.group("b")),
            int(match.group("c")),
            int(match.group("d")),
            int(match.group("e")),
            int(match.group("f")) if match.group("f") is not None else 255,
        )
        if any(value < 0 or value > 255 for value in groups):
            return Result.fail(
                ValidationError(
                    code="INVALID_OBIS_CODE",
                    message=f"OBIS group out of 0..255 range in '{raw}'.",
                    remediation_hint="Each OBIS group (A..F) must be an integer between 0 and 255.",
                )
            )
        return Result.ok(cls(*groups))


@dataclass(frozen=True)
class ObisMapping:
    """Semantic mapping from a canonical OBIS code to Integrena ReadingKind and base unit."""

    obis_code: str
    reading_kind: ReadingKind
    unit: str
    tariff_tier: int
    description: str


def _default_obis_mappings() -> tuple[ObisMapping, ...]:
    mappings: list[ObisMapping] = []
    for tier in range(9):
        tier_label = "total" if tier == 0 else f"tariff {tier}"
        mappings.extend(
            (
                ObisMapping(
                    f"1-0:1.8.{tier}*255",
                    ReadingKind.ACTIVE_ENERGY_IMPORT,
                    "kWh",
                    tier,
                    f"Active energy import ({tier_label})",
                ),
                ObisMapping(
                    f"1-0:2.8.{tier}*255",
                    ReadingKind.ACTIVE_ENERGY_EXPORT,
                    "kWh",
                    tier,
                    f"Active energy export ({tier_label})",
                ),
                ObisMapping(
                    f"1-0:9.8.{tier}*255",
                    ReadingKind.APPARENT_ENERGY_IMPORT,
                    "kVAh",
                    tier,
                    f"Apparent energy import ({tier_label})",
                ),
                ObisMapping(
                    f"1-0:1.6.{tier}*255",
                    ReadingKind.MAX_DEMAND_ACTIVE,
                    "kW",
                    tier,
                    f"Maximum demand active power ({tier_label})",
                ),
                ObisMapping(
                    f"1-0:9.6.{tier}*255",
                    ReadingKind.MAX_DEMAND_APPARENT,
                    "kVA",
                    tier,
                    f"Maximum demand apparent power ({tier_label})",
                ),
            )
        )
    for quadrant, c_group in ((1, 5), (2, 6), (3, 7), (4, 8)):
        mappings.append(
            ObisMapping(
                f"1-0:{c_group}.8.0*255",
                ReadingKind.REACTIVE_ENERGY_Q1_Q4,
                "kvarh",
                0,
                f"Reactive energy quadrant {quadrant}",
            )
        )
    mappings.extend(
        (
            ObisMapping(
                "1-0:13.0.0*255",
                ReadingKind.POWER_FACTOR,
                "1",
                0,
                "Average power factor",
            ),
            ObisMapping(
                "1-0:32.7.0*255",
                ReadingKind.VOLTAGE_AVG,
                "V",
                0,
                "Phase L1 average voltage",
            ),
            ObisMapping(
                "0-0:94.91.13*255",
                ReadingKind.POWER_ON_DURATION,
                "min",
                0,
                "Cumulative meter power-on duration",
            ),
        )
    )
    return tuple(mappings)


class ObisMappingRegistry:
    """Open-Closed OBIS semantic registry extensible by utility repos without modifying core."""

    def __init__(self, initial: tuple[ObisMapping, ...] = ()) -> None:
        self._entries: dict[str, ObisMapping] = {}
        for item in initial:
            registered = self.register(item)
            if registered.is_err:
                raise ValueError(registered.unwrap_err().message)

    @classmethod
    def with_defaults(cls) -> ObisMappingRegistry:
        return cls(_default_obis_mappings())

    def register(self, mapping: ObisMapping) -> Result[ObisMapping, DomainError]:
        parsed = ObisCode.parse(mapping.obis_code)
        if parsed.is_err:
            return Result.fail(parsed.unwrap_err())
        canonical_mapping = ObisMapping(
            obis_code=parsed.unwrap().canonical,
            reading_kind=mapping.reading_kind,
            unit=mapping.unit,
            tariff_tier=mapping.tariff_tier,
            description=mapping.description,
        )
        self._entries[canonical_mapping.obis_code] = canonical_mapping
        return Result.ok(canonical_mapping)

    def resolve(self, raw_obis: str) -> Result[ObisMapping, DomainError]:
        parsed = ObisCode.parse(raw_obis)
        if parsed.is_err:
            return Result.fail(parsed.unwrap_err())
        canonical = parsed.unwrap().canonical
        found = self._entries.get(canonical)
        if found is None:
            return Result.fail(
                ValidationError(
                    code=QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS.value,
                    message=f"OBIS code '{canonical}' is not registered.",
                    remediation_hint=QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS.remediation_hint,
                )
            )
        return Result.ok(found)

    def all_mappings(self) -> tuple[ObisMapping, ...]:
        """Return an immutable snapshot of all registered OBIS semantic mappings."""
        return tuple(self._entries.values())
