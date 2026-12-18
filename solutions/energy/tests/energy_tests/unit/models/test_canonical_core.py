"""Pure unit tests for canonical domain enums and ID prefixes."""

from __future__ import annotations

import pytest

from energy.entities.models import (
    EnergyIdPrefix,
    HesVendor,
    QuarantineReasonCode,
)
from seedwork import generate_id


@pytest.mark.unit
def test_generate_id_uses_expected_canonical_prefix() -> None:
    meter_id = generate_id(EnergyIdPrefix.METER_ASSET)
    assert meter_id.startswith("ig_mtr_")
    assert len(meter_id) == len("ig_mtr_") + 24


@pytest.mark.unit
def test_every_quarantine_reason_has_remediation_hint() -> None:
    for reason in QuarantineReasonCode:
        assert reason.remediation_hint.strip() != ""


@pytest.mark.unit
def test_zonos_vendor_is_supported_built_in() -> None:
    assert HesVendor.ZONOS.value == "zonos"
