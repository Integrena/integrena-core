"""5-digit and 6-digit cumulative meter register rollover calculation utilities."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from seedwork import DomainError, Result, ValidationError

MIN_REGISTER_DIGITS = 4
MAX_REGISTER_DIGITS = 18


@dataclass(frozen=True, slots=True)
class RegisterRolloverDelta:
    """Result of computing consumption delta between two consecutive cumulative readings."""

    delta: Decimal
    rolled_over: bool
    modulus: Decimal
    is_negative_anomaly: bool = False


def register_modulus(register_digits: int) -> Result[Decimal, DomainError]:
    """Return the dial rollover modulus (e.g. 5 digits -> 100000, 6 digits -> 1000000)."""
    if register_digits < MIN_REGISTER_DIGITS or register_digits > MAX_REGISTER_DIGITS:
        return Result.fail(
            ValidationError(
                code="INVALID_REGISTER_DIGITS",
                message=(
                    f"register_digits must be between {MIN_REGISTER_DIGITS} and "
                    f"{MAX_REGISTER_DIGITS}, got {register_digits}."
                ),
                remediation_hint="Configure MeterAsset.register_digits to the physical meter dial width (typically 5 or 6).",
            )
        )
    return Result.ok(Decimal(10) ** register_digits)


def compute_register_delta(
    *,
    previous_reading: Decimal,
    current_reading: Decimal,
    register_digits: int = 5,
    max_rollover_fraction: Decimal = Decimal("0.5"),
) -> Result[RegisterRolloverDelta, DomainError]:
    """Compute exact consumption delta across a mechanical/electronic dial rollover.

    Example (5-digit dial, modulus 100,000):
        ``previous_reading=99998``, ``current_reading=3`` -> ``delta=5``, ``rolled_over=True``
        instead of a corrupt ``-99995`` reading.
    """
    modulus_res = register_modulus(register_digits)
    if modulus_res.is_err:
        return Result.fail(modulus_res.unwrap_err())
    modulus = modulus_res.unwrap()

    if current_reading >= previous_reading:
        return Result.ok(
            RegisterRolloverDelta(
                delta=current_reading - previous_reading,
                rolled_over=False,
                modulus=modulus,
            )
        )

    if (
        previous_reading >= Decimal("0")
        and current_reading >= Decimal("0")
        and previous_reading < modulus
        and current_reading < modulus
    ):
        rolled_delta = (modulus - previous_reading) + current_reading
        # Guard against genuine backward tamper/misread vs dial wrap-around
        if rolled_delta <= (modulus * max_rollover_fraction):
            return Result.ok(
                RegisterRolloverDelta(
                    delta=rolled_delta,
                    rolled_over=True,
                    modulus=modulus,
                )
            )

    return Result.ok(
        RegisterRolloverDelta(
            delta=current_reading - previous_reading,
            rolled_over=False,
            modulus=modulus,
            is_negative_anomaly=True,
        )
    )
