"""Pure unit tests for DisconnectPolicy JSONB config parsing and validation."""

from __future__ import annotations

import pytest

from energy.entities.models import (
    MAX_COMMAND_TTL_MINUTES,
    MAX_COMMANDS_PER_HES_PER_MIN,
    DisconnectPolicy,
)


@pytest.mark.unit
def test_disconnect_policy_config_dict_roundtrips_cleanly() -> None:
    original = DisconnectPolicy.create(
        policy_key="residential_test",
        iana_timezone="Asia/Kolkata",
        allowed_weekdays=(0, 1, 2, 3, 4),
        allowed_window_start_local="09:00",
        allowed_window_end_local="16:00",
        friday_cutoff_local="13:00",
        default_command_ttl_minutes=180,
        max_commands_per_hes_per_min=300,
    ).unwrap()
    rehydrated = DisconnectPolicy.from_config_dict(
        original.to_config_dict(),
        policy_id=original.id,
        policy_key=original.policy_key,
        updated_by=original.updated_by,
        now_utc=original.updated_at_utc,
    ).unwrap()
    assert rehydrated.to_config_dict() == original.to_config_dict()


@pytest.mark.unit
def test_disconnect_policy_from_config_dict_rejects_unknown_keys() -> None:
    res = DisconnectPolicy.from_config_dict(
        {"iana_timezone": "UTC", "unexpected_flag": True},
        policy_id="ig_pol_1",
        policy_key="bad_keys",
    )
    assert res.is_err
    assert res.unwrap_err().code == "UNKNOWN_POLICY_CONFIG_KEYS"


@pytest.mark.unit
def test_disconnect_policy_from_config_dict_rejects_non_bool_flags() -> None:
    for bad_val in ("false", 0, 1, None):
        res = DisconnectPolicy.from_config_dict(
            {"block_life_support": bad_val},
            policy_id="ig_pol_1",
            policy_key="bad_bool",
        )
        assert res.is_err
        assert res.unwrap_err().code == "INVALID_POLICY_BOOLEAN"


@pytest.mark.unit
def test_disconnect_policy_from_config_dict_enforces_numeric_upper_bounds() -> None:
    too_long_ttl = DisconnectPolicy.from_config_dict(
        {"default_command_ttl_minutes": MAX_COMMAND_TTL_MINUTES + 1},
        policy_id="ig_pol_1",
        policy_key="bad_ttl",
    )
    assert too_long_ttl.is_err

    too_fast_rate = DisconnectPolicy.from_config_dict(
        {"max_commands_per_hes_per_min": MAX_COMMANDS_PER_HES_PER_MIN + 1},
        policy_id="ig_pol_1",
        policy_key="bad_rate",
    )
    assert too_fast_rate.is_err
