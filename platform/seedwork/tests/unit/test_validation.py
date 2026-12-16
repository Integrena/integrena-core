"""Pure unit tests for platform/seedwork shared validation helpers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from seedwork import (
    is_valid_sha256,
    normalize_optional_utc,
    require_aware_utc,
    validate_http_status_code,
)


@pytest.mark.unit
def test_is_valid_sha256_accepts_lowercase_hex_and_rejects_invalid() -> None:
    assert is_valid_sha256("a" * 64) is True
    assert is_valid_sha256("0123456789abcdef" * 4) is True
    assert is_valid_sha256("A" * 64) is False
    assert is_valid_sha256("a" * 63) is False
    assert is_valid_sha256("g" * 64) is False


@pytest.mark.unit
def test_require_aware_utc_rejects_naive_timestamp() -> None:
    naive = datetime(2026, 7, 1, 12, 0, 0)
    err = require_aware_utc(naive, "created_at_utc")
    assert err is not None
    assert err.code == "NAIVE_TIMESTAMP"
    assert require_aware_utc(datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC), "created_at_utc") is None


@pytest.mark.unit
def test_normalize_optional_utc_converts_offset_timestamps() -> None:
    plus_two = timezone(timedelta(hours=2))
    res = normalize_optional_utc(datetime(2026, 7, 1, 14, 0, 0, tzinfo=plus_two), field_name="ts")
    assert res.is_ok
    assert res.unwrap() == datetime(2026, 7, 1, 12, 0, 0, tzinfo=UTC)

    default_res = normalize_optional_utc(None, field_name="ts")
    assert default_res.is_ok
    assert default_res.unwrap().tzinfo is UTC

    naive_res = normalize_optional_utc(datetime(2026, 7, 1, 12, 0, 0), field_name="ts")
    assert naive_res.is_err
    assert naive_res.unwrap_err().code == "NAIVE_TIMESTAMP"


@pytest.mark.unit
def test_validate_http_status_code_checks_rfc_range_and_booleans() -> None:
    assert validate_http_status_code(None) is None
    assert validate_http_status_code(200) is None
    assert validate_http_status_code(599) is None
    assert validate_http_status_code(99) is not None
    assert validate_http_status_code(600) is not None
    assert validate_http_status_code(True) is not None
