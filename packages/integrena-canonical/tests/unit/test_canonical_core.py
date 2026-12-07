"""Pure unit tests for integrena-canonical primitives."""

from __future__ import annotations

import pytest

from integrena_canonical import (
    DomainError,
    HesVendor,
    IdPrefix,
    QuarantineReasonCode,
    Result,
    generate_id,
)


def test_generate_id_uses_expected_prefix() -> None:
    meter_id = generate_id(IdPrefix.METER_ASSET)
    assert meter_id.startswith("ig_mtr_")
    assert len(meter_id) == len("ig_mtr_") + 24


def test_result_ok_returns_value() -> None:
    outcome: Result[str, DomainError] = Result.ok("MTR-1001")
    assert outcome.is_ok
    assert not outcome.is_err
    assert outcome.unwrap() == "MTR-1001"


def test_result_fail_returns_domain_error() -> None:
    err = DomainError(code="INVALID_OBIS", message="Malformed OBIS code.")
    outcome: Result[str, DomainError] = Result.fail(err)
    assert outcome.is_err
    assert outcome.unwrap_err() == err


def test_every_quarantine_reason_has_remediation_hint() -> None:
    for reason in QuarantineReasonCode:
        assert reason.remediation_hint.strip() != ""


def test_result_ok_none_preserves_success_state() -> None:
    outcome: Result[None, DomainError] = Result.ok(None)
    assert outcome.is_ok
    assert not outcome.is_err
    assert outcome.unwrap() is None


def test_zonos_vendor_is_supported_built_in() -> None:
    assert HesVendor.ZONOS.value == "zonos"


def test_result_rejects_empty_instantiation() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        Result()


def test_result_rejects_dual_value_and_error_instantiation() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        Result(_value="ok", _error=DomainError(code="ERR", message="bad"))


def test_generate_id_rejects_blank_prefix() -> None:
    with pytest.raises(ValueError, match="non-empty"):
        generate_id("   ")


def test_result_unwrap_raises_on_failed_result() -> None:
    outcome: Result[str, DomainError] = Result.fail(DomainError(code="ERR", message="failed"))
    with pytest.raises(ValueError, match="Cannot unwrap failed Result"):
        outcome.unwrap()


def test_result_unwrap_err_raises_on_successful_result() -> None:
    outcome: Result[str, DomainError] = Result.ok("value")
    with pytest.raises(ValueError, match="Cannot unwrap_err on successful Result"):
        outcome.unwrap_err()
