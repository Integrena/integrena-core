"""Pure IEC 61968 CIM Premise (Physical Location) domain model."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from energy.entities.models.enums import PremiseType
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import DomainError, Result, ValidationError, generate_id
from seedwork.validation import normalize_optional_utc

_MIN_LAT = Decimal("-90")
_MAX_LAT = Decimal("90")
_MIN_LON = Decimal("-180")
_MAX_LON = Decimal("180")


def _clean(value: str | None) -> str | None:
    return value.strip() if value and value.strip() else None


@dataclass(frozen=True)
class Premise:
    """Authoritative physical utility premise / service location keyed by ``premise_code``."""

    id: str
    premise_code: str
    street_address: str | None = None
    city: str | None = None
    state_region: str | None = None
    postal_code: str | None = None
    country_code: str = "US"
    premise_type: PremiseType | None = None
    latitude: Decimal | None = None
    longitude: Decimal | None = None
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        premise_code: str,
        street_address: str | None = None,
        city: str | None = None,
        state_region: str | None = None,
        postal_code: str | None = None,
        country_code: str = "US",
        premise_type: PremiseType | None = None,
        latitude: Decimal | None = None,
        longitude: Decimal | None = None,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        premise_id: str | None = None,
    ) -> Result[Premise, DomainError]:
        clean_code = premise_code.strip()
        if not clean_code:
            return Result.fail(
                ValidationError(
                    code="INVALID_PREMISE_CODE",
                    message="premise_code must be non-empty.",
                    remediation_hint="Provide a non-blank premise identifier from CIS.",
                )
            )
        if latitude is not None and (
            not latitude.is_finite() or latitude < _MIN_LAT or latitude > _MAX_LAT
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_COORDINATES",
                    message="Premise latitude must be a finite number between -90 and 90.",
                    remediation_hint="Verify geospatial latitude values in CIS/GIS.",
                )
            )
        if longitude is not None and (
            not longitude.is_finite() or longitude < _MIN_LON or longitude > _MAX_LON
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_COORDINATES",
                    message="Premise longitude must be a finite number between -180 and 180.",
                    remediation_hint="Verify geospatial longitude values in CIS/GIS.",
                )
            )
        clean_country = country_code.strip().upper() or "US"
        if len(clean_country) > 8:
            return Result.fail(
                ValidationError(
                    code="INVALID_COUNTRY_CODE",
                    message="country_code must be at most 8 characters (ISO-3166 code).",
                    remediation_hint="Use an ISO-3166 alpha-2/3 code such as 'US' or 'CA'.",
                )
            )
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        return Result.ok(
            cls(
                id=_clean(premise_id) or generate_id(EnergyIdPrefix.PREMISE),
                premise_code=clean_code,
                street_address=_clean(street_address),
                city=_clean(city),
                state_region=_clean(state_region),
                postal_code=_clean(postal_code),
                country_code=clean_country,
                premise_type=premise_type,
                latitude=latitude,
                longitude=longitude,
                source_connection_id=_clean(source_connection_id),
                source_event_id=_clean(source_event_id),
                updated_at_utc=upd_res.unwrap(),
            )
        )
