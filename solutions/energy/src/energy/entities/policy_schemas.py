"""Energy vertical policy type descriptors registered into platform/policies via IoC."""

from __future__ import annotations

from typing import Final

from energy.entities.models import (
    MAX_COMMAND_TTL_MINUTES,
    MAX_COMMANDS_PER_HES_PER_MIN,
    DisconnectPolicy,
)
from policies import (
    PolicyFieldSpec,
    PolicyFieldType,
    PolicyTypeDescriptor,
    PolicyTypeRegistry,
)
from seedwork import DomainError, JsonDict, Result

ENERGY_REMOTE_DISCONNECT_POLICY_TYPE: Final[str] = "energy.remote_disconnect"


def _validate_remote_disconnect_config(config: JsonDict) -> Result[JsonDict, DomainError]:
    parsed = DisconnectPolicy.from_config_dict(config)
    if parsed.is_err:
        return Result.fail(parsed.unwrap_err())
    return Result.ok(parsed.unwrap().to_config_dict())


def build_remote_disconnect_policy_descriptor() -> PolicyTypeDescriptor:
    """Return the typed schema and UI field descriptor for credit-driven remote disconnect."""
    default_policy = DisconnectPolicy.create().unwrap()
    return PolicyTypeDescriptor(
        policy_type=ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
        display_name="Remote Disconnection Policy",
        description=(
            "Regulatory business windows, happy-hour blackouts, holiday/moratorium rules, "
            "safety safeguards, TTL, and per-HES rate caps for remote meter disconnection."
        ),
        category="Energy Control",
        default_config=default_policy.to_config_dict(),
        fields=(
            PolicyFieldSpec(
                key="iana_timezone",
                label="Utility Timezone (IANA)",
                field_type=PolicyFieldType.STRING,
                section="Business Windows",
                description="Local IANA timezone used to evaluate business hours and holidays.",
                default_value="Asia/Kolkata",
                placeholder="Asia/Kolkata",
            ),
            PolicyFieldSpec(
                key="allowed_weekdays",
                label="Allowed Business Days",
                field_type=PolicyFieldType.WEEKDAYS,
                section="Business Windows",
                description="Days of the week when remote disconnection is permitted.",
                default_value=[0, 1, 2, 3, 4],
            ),
            PolicyFieldSpec(
                key="allowed_window_start_local",
                label="Window Start (Local HH:MM)",
                field_type=PolicyFieldType.TIME_HHMM,
                section="Business Windows",
                default_value="09:00",
                placeholder="09:00",
            ),
            PolicyFieldSpec(
                key="allowed_window_end_local",
                label="Window End (Local HH:MM)",
                field_type=PolicyFieldType.TIME_HHMM,
                section="Business Windows",
                default_value="16:00",
                placeholder="16:00",
            ),
            PolicyFieldSpec(
                key="friday_cutoff_local",
                label="Friday Cutoff (Optional HH:MM)",
                field_type=PolicyFieldType.TIME_HHMM,
                section="Business Windows",
                required=False,
                default_value="13:00",
                placeholder="13:00",
            ),
            PolicyFieldSpec(
                key="happy_hour_blackouts",
                label="Happy Hour Blackouts",
                field_type=PolicyFieldType.TIME_RANGES,
                section="Happy Hours",
                description="Local-time blackout intervals during which disconnections pause.",
                required=False,
                default_value=[],
            ),
            PolicyFieldSpec(
                key="block_holidays",
                label="Block Public Holidays & Festivals",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Defer disconnections until the next permitted business window.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="block_day_before_holiday",
                label="Block Day Before Holiday",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Prevent disconnections on the eve of a public holiday.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="block_moratoriums",
                label="Enforce Weather & Regulatory Moratoriums",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Honor utility-wide and feeder-scoped moratorium events.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="require_payment_recheck",
                label="Live CIS Payment Recheck Before Dispatch",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Fail-closed live balance verification right before calling HES.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="block_life_support",
                label="Protect Life-Support Premises",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Hard-block premises flagged with medical life-support equipment.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="block_critical_consumers",
                label="Protect Critical Infrastructure",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Hard-block hospitals, water treatment, and emergency accounts.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="block_active_dispute",
                label="Block Active Billing Dispute / Payment Plan",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Skip meters with an open customer dispute or active installment plan.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="block_active_outage",
                label="Block Active Outage Premises",
                field_type=PolicyFieldType.BOOLEAN,
                section="Safety & Regulatory Safeguards",
                description="Do not send disconnect relays while the meter has an open outage.",
                default_value=True,
            ),
            PolicyFieldSpec(
                key="default_command_ttl_minutes",
                label="Default Command TTL (Minutes)",
                field_type=PolicyFieldType.INTEGER,
                section="Execution & Throttling",
                default_value=240,
                min_value=1,
                max_value=MAX_COMMAND_TTL_MINUTES,
            ),
            PolicyFieldSpec(
                key="max_commands_per_hes_per_min",
                label="Per-HES Rate Cap (Commands/Min)",
                field_type=PolicyFieldType.INTEGER,
                section="Execution & Throttling",
                default_value=500,
                min_value=1,
                max_value=MAX_COMMANDS_PER_HES_PER_MIN,
            ),
            PolicyFieldSpec(
                key="cancel_hes_on_expiry",
                label="Send HES Cancel on TTL Expiry",
                field_type=PolicyFieldType.BOOLEAN,
                section="Execution & Throttling",
                description="Dispatch best-effort cancel to HES if an async command expires.",
                default_value=True,
            ),
        ),
        validator=_validate_remote_disconnect_config,
    )


def build_energy_policy_type_registry() -> PolicyTypeRegistry:
    """Build the IoC PolicyTypeRegistry pre-loaded with all Energy solution policy schemas."""
    return PolicyTypeRegistry((build_remote_disconnect_policy_descriptor(),))
