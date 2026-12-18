"""Pure domain models for DB-Configurable Disconnect Policies, Utility Calendar, and Device Commands."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from typing import Final
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from energy.entities.models.enums import (
    CalendarEventKind,
    CommandResponseMode,
    CommandTransport,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    ValidationError,
    generate_id,
)
from seedwork.validation import normalize_optional_utc

_HHMM_RE: Final[re.Pattern[str]] = re.compile(r"^([01][0-9]|2[0-3]):[0-5][0-9]$")
_POLICY_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
MAX_COMMAND_TTL_MINUTES: Final[int] = 43200
MAX_COMMANDS_PER_HES_PER_MIN: Final[int] = 100000

_DISCONNECT_POLICY_CONFIG_KEYS: Final[frozenset[str]] = frozenset(
    {
        "iana_timezone",
        "allowed_weekdays",
        "allowed_window_start_local",
        "allowed_window_end_local",
        "friday_cutoff_local",
        "happy_hour_blackouts",
        "block_holidays",
        "block_day_before_holiday",
        "block_moratoriums",
        "require_payment_recheck",
        "block_life_support",
        "block_critical_consumers",
        "block_active_dispute",
        "block_active_outage",
        "default_command_ttl_minutes",
        "cancel_hes_on_expiry",
        "max_commands_per_hes_per_min",
    }
)


def _parse_bool_field(
    config: JsonDict,
    key: str,
    *,
    default: bool = True,
) -> Result[bool, DomainError]:
    if key not in config:
        return Result.ok(default)
    val = config[key]
    if not isinstance(val, bool):
        return Result.fail(
            ValidationError(
                code="INVALID_POLICY_BOOLEAN",
                message=f"Policy field '{key}' must be a JSON boolean, got {type(val).__name__}.",
                remediation_hint=f"Set '{key}' to true or false.",
            )
        )
    return Result.ok(val)


TERMINAL_DEVICE_COMMAND_STATUSES: Final[frozenset[DeviceCommandStatus]] = frozenset(
    {
        DeviceCommandStatus.SUCCEEDED,
        DeviceCommandStatus.FAILED,
        DeviceCommandStatus.SKIPPED,
        DeviceCommandStatus.BLOCKED,
        DeviceCommandStatus.EXPIRED,
        DeviceCommandStatus.CANCELLED,
    }
)

TERMINAL_DEVICE_COMMAND_BATCH_STATUSES: Final[frozenset[DeviceCommandBatchStatus]] = frozenset(
    {
        DeviceCommandBatchStatus.COMPLETED,
        DeviceCommandBatchStatus.PARTIAL,
        DeviceCommandBatchStatus.EXPIRED,
        DeviceCommandBatchStatus.CANCELLED,
    }
)


def _validate_hhmm(value: str, *, field_name: str) -> Result[str, DomainError]:
    cleaned = value.strip()
    if not _HHMM_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_LOCAL_TIME",
                message=f"{field_name} must be in 24-hour 'HH:MM' format, got '{value}'.",
                remediation_hint="Use 24-hour HH:MM values such as '09:00' or '16:30'.",
            )
        )
    return Result.ok(cleaned)


@dataclass(frozen=True)
class HappyHourBlackout:
    """Explicit local-time blackout interval when remote disconnects are prohibited."""

    start_local: str
    end_local: str
    label: str

    @classmethod
    def create(
        cls,
        *,
        start_local: str,
        end_local: str,
        label: str,
    ) -> Result[HappyHourBlackout, DomainError]:
        s_res = _validate_hhmm(start_local, field_name="start_local")
        if s_res.is_err:
            return Result.fail(s_res.unwrap_err())
        e_res = _validate_hhmm(end_local, field_name="end_local")
        if e_res.is_err:
            return Result.fail(e_res.unwrap_err())
        clean_start = s_res.unwrap()
        clean_end = e_res.unwrap()
        if clean_end <= clean_start:
            return Result.fail(
                ValidationError(
                    code="INVALID_HAPPY_HOUR_WINDOW",
                    message=(
                        f"Happy hour end_local ('{clean_end}') must be strictly after "
                        f"start_local ('{clean_start}')."
                    ),
                    remediation_hint="Split overnight blackouts into two same-day intervals.",
                )
            )
        clean_label = label.strip()
        if not clean_label:
            return Result.fail(
                ValidationError(
                    code="INVALID_HAPPY_HOUR_LABEL",
                    message="Happy hour label must be non-empty.",
                    remediation_hint="Provide a descriptive label such as 'Peak Midday Happy Hour'.",
                )
            )
        return Result.ok(cls(start_local=clean_start, end_local=clean_end, label=clean_label))


@dataclass(frozen=True)
class DisconnectPolicy:
    """DB-configurable utility rules governing credit-driven remote meter disconnection."""

    id: str
    policy_key: str
    iana_timezone: str
    allowed_weekdays: tuple[int, ...] = (0, 1, 2, 3, 4)
    allowed_window_start_local: str = "09:00"
    allowed_window_end_local: str = "16:00"
    friday_cutoff_local: str | None = "13:00"
    happy_hour_blackouts: tuple[HappyHourBlackout, ...] = ()
    block_holidays: bool = True
    block_day_before_holiday: bool = True
    block_moratoriums: bool = True
    require_payment_recheck: bool = True
    block_life_support: bool = True
    block_critical_consumers: bool = True
    block_active_dispute: bool = True
    block_active_outage: bool = True
    default_command_ttl_minutes: int = 240
    cancel_hes_on_expiry: bool = True
    max_commands_per_hes_per_min: int = 500
    updated_by: str = "SYSTEM"
    updated_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    @classmethod
    def create(
        cls,
        *,
        policy_key: str = "credit_disconnect_default",
        iana_timezone: str = "Asia/Kolkata",
        allowed_weekdays: Sequence[int] = (0, 1, 2, 3, 4),
        allowed_window_start_local: str = "09:00",
        allowed_window_end_local: str = "16:00",
        friday_cutoff_local: str | None = "13:00",
        happy_hour_blackouts: Sequence[HappyHourBlackout] = (),
        block_holidays: bool = True,
        block_day_before_holiday: bool = True,
        block_moratoriums: bool = True,
        require_payment_recheck: bool = True,
        block_life_support: bool = True,
        block_critical_consumers: bool = True,
        block_active_dispute: bool = True,
        block_active_outage: bool = True,
        default_command_ttl_minutes: int = 240,
        cancel_hes_on_expiry: bool = True,
        max_commands_per_hes_per_min: int = 500,
        updated_by: str = "SYSTEM",
        now_utc: datetime | None = None,
        policy_id: str | None = None,
    ) -> Result[DisconnectPolicy, DomainError]:
        clean_key = policy_key.strip().lower()
        if not _POLICY_KEY_RE.match(clean_key):
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_KEY",
                    message=f"policy_key '{policy_key}' must be 2-63 lowercase alphanumeric/hyphen/underscore chars.",
                    remediation_hint="Use a key like 'credit_disconnect_default'.",
                )
            )
        clean_tz = iana_timezone.strip()
        try:
            ZoneInfo(clean_tz)
        except (ZoneInfoNotFoundError, ValueError):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMEZONE",
                    message=f"Unknown IANA timezone '{iana_timezone}'.",
                    remediation_hint="Provide a valid IANA timezone (e.g. 'Asia/Kolkata' or 'America/Chicago').",
                )
            )
        raw_days = list(allowed_weekdays)
        if not raw_days or any(isinstance(d, bool) or d < 0 or d > 6 for d in raw_days):
            return Result.fail(
                ValidationError(
                    code="INVALID_ALLOWED_WEEKDAYS",
                    message="allowed_weekdays must contain one or more weekday integers in 0..6 (0=Mon..6=Sun).",
                    remediation_hint="Specify weekdays such as [0, 1, 2, 3, 4] for Monday through Friday.",
                )
            )
        deduped_days = tuple(sorted(set(raw_days)))
        start_res = _validate_hhmm(
            allowed_window_start_local,
            field_name="allowed_window_start_local",
        )
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
        end_res = _validate_hhmm(
            allowed_window_end_local,
            field_name="allowed_window_end_local",
        )
        if end_res.is_err:
            return Result.fail(end_res.unwrap_err())
        clean_start = start_res.unwrap()
        clean_end = end_res.unwrap()
        if clean_end <= clean_start:
            return Result.fail(
                ValidationError(
                    code="INVALID_ALLOWED_WINDOW",
                    message=(
                        f"allowed_window_end_local ('{clean_end}') must be strictly after "
                        f"allowed_window_start_local ('{clean_start}')."
                    ),
                    remediation_hint="Configure a valid daytime disconnect window (e.g. 09:00 to 16:00).",
                )
            )
        clean_friday: str | None = None
        if friday_cutoff_local is not None and friday_cutoff_local.strip():
            fri_res = _validate_hhmm(friday_cutoff_local, field_name="friday_cutoff_local")
            if fri_res.is_err:
                return Result.fail(fri_res.unwrap_err())
            clean_friday = fri_res.unwrap()
            if clean_friday <= clean_start or clean_friday > clean_end:
                return Result.fail(
                    ValidationError(
                        code="INVALID_FRIDAY_CUTOFF",
                        message=(
                            f"friday_cutoff_local ('{clean_friday}') must be within "
                            f"({clean_start}, {clean_end}]."
                        ),
                        remediation_hint="Set friday_cutoff_local after window start and at/before window end.",
                    )
                )
        if (
            isinstance(default_command_ttl_minutes, bool)
            or default_command_ttl_minutes < 1
            or default_command_ttl_minutes > MAX_COMMAND_TTL_MINUTES
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_COMMAND_TTL",
                    message=(
                        f"default_command_ttl_minutes must be between 1 and "
                        f"{MAX_COMMAND_TTL_MINUTES}."
                    ),
                    remediation_hint="Provide a valid TTL in minutes (e.g. 240 for 4 hours).",
                )
            )
        if (
            isinstance(max_commands_per_hes_per_min, bool)
            or max_commands_per_hes_per_min < 1
            or max_commands_per_hes_per_min > MAX_COMMANDS_PER_HES_PER_MIN
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_HES_RATE_LIMIT",
                    message=(
                        f"max_commands_per_hes_per_min must be between 1 and "
                        f"{MAX_COMMANDS_PER_HES_PER_MIN}."
                    ),
                    remediation_hint="Provide a valid per-HES rate limit (e.g. 500).",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        resolved_id = (
            policy_id.strip() if policy_id and policy_id.strip() else None
        ) or generate_id(EnergyIdPrefix.POLICY)
        return Result.ok(
            cls(
                id=resolved_id,
                policy_key=clean_key,
                iana_timezone=clean_tz,
                allowed_weekdays=deduped_days,
                allowed_window_start_local=clean_start,
                allowed_window_end_local=clean_end,
                friday_cutoff_local=clean_friday,
                happy_hour_blackouts=tuple(happy_hour_blackouts),
                block_holidays=block_holidays,
                block_day_before_holiday=block_day_before_holiday,
                block_moratoriums=block_moratoriums,
                require_payment_recheck=require_payment_recheck,
                block_life_support=block_life_support,
                block_critical_consumers=block_critical_consumers,
                block_active_dispute=block_active_dispute,
                block_active_outage=block_active_outage,
                default_command_ttl_minutes=default_command_ttl_minutes,
                cancel_hes_on_expiry=cancel_hes_on_expiry,
                max_commands_per_hes_per_min=max_commands_per_hes_per_min,
                updated_by=updated_by.strip() or "SYSTEM",
                updated_at_utc=ts,
            )
        )

    def to_config_dict(self) -> JsonDict:
        """Serialize typed policy rules to a validated JSONB dictionary for platform/policies."""
        blackouts: list[JsonValue] = [
            {
                "start_local": hh.start_local,
                "end_local": hh.end_local,
                "label": hh.label,
            }
            for hh in self.happy_hour_blackouts
        ]
        weekdays: list[JsonValue] = list(self.allowed_weekdays)
        return {
            "iana_timezone": self.iana_timezone,
            "allowed_weekdays": weekdays,
            "allowed_window_start_local": self.allowed_window_start_local,
            "allowed_window_end_local": self.allowed_window_end_local,
            "friday_cutoff_local": self.friday_cutoff_local,
            "happy_hour_blackouts": blackouts,
            "block_holidays": self.block_holidays,
            "block_day_before_holiday": self.block_day_before_holiday,
            "block_moratoriums": self.block_moratoriums,
            "require_payment_recheck": self.require_payment_recheck,
            "block_life_support": self.block_life_support,
            "block_critical_consumers": self.block_critical_consumers,
            "block_active_dispute": self.block_active_dispute,
            "block_active_outage": self.block_active_outage,
            "default_command_ttl_minutes": self.default_command_ttl_minutes,
            "cancel_hes_on_expiry": self.cancel_hes_on_expiry,
            "max_commands_per_hes_per_min": self.max_commands_per_hes_per_min,
        }

    @classmethod
    def from_config_dict(
        cls,
        config: JsonDict,
        *,
        policy_key: str = "credit_disconnect_default",
        policy_id: str | None = None,
        updated_by: str = "SYSTEM",
        now_utc: datetime | None = None,
    ) -> Result[DisconnectPolicy, DomainError]:
        """Parse and strictly validate a generic policy config_json into a DisconnectPolicy."""
        unknown_keys = sorted(set(config.keys()) - _DISCONNECT_POLICY_CONFIG_KEYS)
        if unknown_keys:
            return Result.fail(
                ValidationError(
                    code="UNKNOWN_POLICY_CONFIG_KEYS",
                    message=f"Unknown remote disconnect policy fields: {', '.join(unknown_keys)}.",
                    remediation_hint="Remove unrecognized configuration keys and match the policy schema.",
                )
            )
        raw_tz = config.get("iana_timezone", "Asia/Kolkata")
        if not isinstance(raw_tz, str):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMEZONE",
                    message="iana_timezone must be a string.",
                    remediation_hint="Provide a valid IANA timezone such as 'Asia/Kolkata'.",
                )
            )
        raw_days = config.get("allowed_weekdays", [0, 1, 2, 3, 4])
        if not isinstance(raw_days, list) or not all(
            isinstance(d, int) and not isinstance(d, bool) for d in raw_days
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_ALLOWED_WEEKDAYS",
                    message="allowed_weekdays must be a non-empty list of integers 0..6.",
                    remediation_hint="Use 0=Mon through 6=Sun.",
                )
            )
        weekdays_ints: list[int] = [d for d in raw_days if isinstance(d, int)]

        raw_start = config.get("allowed_window_start_local", "09:00")
        raw_end = config.get("allowed_window_end_local", "16:00")
        raw_fri = config.get("friday_cutoff_local", "13:00")
        if not isinstance(raw_start, str) or not isinstance(raw_end, str):
            return Result.fail(
                ValidationError(
                    code="INVALID_LOCAL_TIME",
                    message="allowed_window_start_local and allowed_window_end_local must be strings.",
                    remediation_hint="Use 24-hour 'HH:MM' format.",
                )
            )
        if raw_fri is not None and not isinstance(raw_fri, str):
            return Result.fail(
                ValidationError(
                    code="INVALID_LOCAL_TIME",
                    message="friday_cutoff_local must be a string or null.",
                    remediation_hint="Use 24-hour 'HH:MM' format or null.",
                )
            )

        raw_hh = config.get("happy_hour_blackouts", [])
        if not isinstance(raw_hh, list):
            return Result.fail(
                ValidationError(
                    code="INVALID_HAPPY_HOUR_WINDOW",
                    message="happy_hour_blackouts must be a list of interval objects.",
                    remediation_hint="Provide [{start_local, end_local, label}, ...].",
                )
            )
        parsed_hh: list[HappyHourBlackout] = []
        for idx, item in enumerate(raw_hh):
            if not isinstance(item, dict):
                return Result.fail(
                    ValidationError(
                        code="INVALID_HAPPY_HOUR_WINDOW",
                        message=f"happy_hour_blackouts[{idx}] must be an object.",
                        remediation_hint="Provide start_local, end_local, and label strings.",
                    )
                )
            s_val = item.get("start_local")
            e_val = item.get("end_local")
            l_val = item.get("label")
            if (
                not isinstance(s_val, str)
                or not isinstance(e_val, str)
                or not isinstance(l_val, str)
            ):
                return Result.fail(
                    ValidationError(
                        code="INVALID_HAPPY_HOUR_WINDOW",
                        message=(
                            f"happy_hour_blackouts[{idx}] requires string start_local, "
                            "end_local, and label."
                        ),
                        remediation_hint="Provide start_local, end_local, and label strings.",
                    )
                )
            hh_res = HappyHourBlackout.create(
                start_local=s_val,
                end_local=e_val,
                label=l_val,
            )
            if hh_res.is_err:
                return Result.fail(hh_res.unwrap_err())
            parsed_hh.append(hh_res.unwrap())

        raw_ttl = config.get("default_command_ttl_minutes", 240)
        raw_rate = config.get("max_commands_per_hes_per_min", 500)
        if isinstance(raw_ttl, bool) or not isinstance(raw_ttl, int):
            return Result.fail(
                ValidationError(
                    code="INVALID_COMMAND_TTL",
                    message="default_command_ttl_minutes must be an integer.",
                    remediation_hint="Provide a positive integer in minutes.",
                )
            )
        if isinstance(raw_rate, bool) or not isinstance(raw_rate, int):
            return Result.fail(
                ValidationError(
                    code="INVALID_HES_RATE_LIMIT",
                    message="max_commands_per_hes_per_min must be an integer.",
                    remediation_hint="Provide a positive integer rate cap.",
                )
            )

        bool_fields: dict[str, bool] = {}
        for bool_key in (
            "block_holidays",
            "block_day_before_holiday",
            "block_moratoriums",
            "require_payment_recheck",
            "block_life_support",
            "block_critical_consumers",
            "block_active_dispute",
            "block_active_outage",
            "cancel_hes_on_expiry",
        ):
            parsed_bool = _parse_bool_field(config, bool_key, default=True)
            if parsed_bool.is_err:
                return Result.fail(parsed_bool.unwrap_err())
            bool_fields[bool_key] = parsed_bool.unwrap()

        return cls.create(
            policy_key=policy_key,
            iana_timezone=raw_tz,
            allowed_weekdays=weekdays_ints,
            allowed_window_start_local=raw_start,
            allowed_window_end_local=raw_end,
            friday_cutoff_local=raw_fri if raw_fri and raw_fri.strip() else None,
            happy_hour_blackouts=tuple(parsed_hh),
            block_holidays=bool_fields["block_holidays"],
            block_day_before_holiday=bool_fields["block_day_before_holiday"],
            block_moratoriums=bool_fields["block_moratoriums"],
            require_payment_recheck=bool_fields["require_payment_recheck"],
            block_life_support=bool_fields["block_life_support"],
            block_critical_consumers=bool_fields["block_critical_consumers"],
            block_active_dispute=bool_fields["block_active_dispute"],
            block_active_outage=bool_fields["block_active_outage"],
            default_command_ttl_minutes=raw_ttl,
            cancel_hes_on_expiry=bool_fields["cancel_hes_on_expiry"],
            max_commands_per_hes_per_min=raw_rate,
            updated_by=updated_by,
            now_utc=now_utc,
            policy_id=policy_id,
        )


@dataclass(frozen=True)
class UtilityCalendarEvent:
    """Holiday, festival, weather moratorium, or blackout date (utility-wide or feeder-scoped)."""

    id: str
    event_date: date
    kind: CalendarEventKind
    name: str
    scope_feeder_id: str | None = None
    is_active: bool = True
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    @classmethod
    def create(
        cls,
        *,
        event_date: date,
        kind: CalendarEventKind,
        name: str,
        scope_feeder_id: str | None = None,
        is_active: bool = True,
        now_utc: datetime | None = None,
        event_id: str | None = None,
    ) -> Result[UtilityCalendarEvent, DomainError]:
        clean_name = name.strip()
        if not clean_name:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALENDAR_EVENT_NAME",
                    message="Calendar event name must be non-empty.",
                    remediation_hint="Provide a descriptive holiday or moratorium name.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        resolved_id = (event_id.strip() if event_id and event_id.strip() else None) or generate_id(
            EnergyIdPrefix.CALENDAR_EVENT
        )
        clean_feeder = (
            scope_feeder_id.strip() if scope_feeder_id and scope_feeder_id.strip() else None
        )
        return Result.ok(
            cls(
                id=resolved_id,
                event_date=event_date,
                kind=kind,
                name=clean_name,
                scope_feeder_id=clean_feeder,
                is_active=is_active,
                created_at_utc=ts,
            )
        )


@dataclass(frozen=True)
class DeviceCommandBatch:
    """Durable execution aggregate for a multi-meter MDM remote command batch."""

    id: str
    external_batch_id: str
    source_system: str
    source_transport: CommandTransport
    command_type: DeviceCommandType
    response_mode: CommandResponseMode
    callback_transport: CommandTransport
    callback_target: str | None
    status: DeviceCommandBatchStatus
    temporal_workflow_id: str | None
    raw_event_id: str | None
    expires_at_utc: datetime
    policy_key: str = "credit_disconnect_default"
    total_count: int = 0
    succeeded_count: int = 0
    failed_count: int = 0
    skipped_count: int = 0
    blocked_count: int = 0
    expired_count: int = 0
    cancelled_count: int = 0
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    completed_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        external_batch_id: str,
        source_system: str,
        source_transport: CommandTransport,
        command_type: DeviceCommandType,
        response_mode: CommandResponseMode,
        callback_transport: CommandTransport,
        expires_at_utc: datetime,
        total_count: int,
        policy_key: str = "credit_disconnect_default",
        callback_target: str | None = None,
        temporal_workflow_id: str | None = None,
        raw_event_id: str | None = None,
        now_utc: datetime | None = None,
        batch_id: str | None = None,
    ) -> Result[DeviceCommandBatch, DomainError]:
        clean_ext = external_batch_id.strip()
        clean_src = source_system.strip().lower()
        clean_policy_key = policy_key.strip().lower()
        if not clean_ext or not clean_src:
            return Result.fail(
                ValidationError(
                    code="INVALID_COMMAND_BATCH",
                    message="external_batch_id and source_system must be non-empty.",
                    remediation_hint="Provide non-blank external_batch_id and source_system.",
                )
            )
        if not _POLICY_KEY_RE.match(clean_policy_key):
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_KEY",
                    message=f"policy_key '{policy_key}' must be 2-63 lowercase chars.",
                    remediation_hint="Provide a valid registered policy_key.",
                )
            )
        if expires_at_utc.tzinfo is None or expires_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="expires_at_utc must be timezone-aware UTC.",
                    remediation_hint="Provide a timezone-aware UTC expiry timestamp.",
                )
            )
        if isinstance(total_count, bool) or total_count < 1:
            return Result.fail(
                ValidationError(
                    code="EMPTY_COMMAND_BATCH",
                    message="DeviceCommandBatch requires at least one meter command.",
                    remediation_hint="Include one or more meter commands in the batch request.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        exp_utc = expires_at_utc.astimezone(UTC)
        if exp_utc <= ts:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_EXPIRY",
                    message="expires_at_utc must be strictly after created_at_utc.",
                    remediation_hint="Set expires_at_utc to a future UTC timestamp.",
                )
            )
        resolved_id = (batch_id.strip() if batch_id and batch_id.strip() else None) or generate_id(
            EnergyIdPrefix.DEVICE_COMMAND_BATCH
        )
        return Result.ok(
            cls(
                id=resolved_id,
                external_batch_id=clean_ext,
                source_system=clean_src,
                source_transport=source_transport,
                command_type=command_type,
                response_mode=response_mode,
                callback_transport=callback_transport,
                callback_target=(
                    callback_target.strip() if callback_target and callback_target.strip() else None
                ),
                status=DeviceCommandBatchStatus.RECEIVED,
                temporal_workflow_id=(
                    temporal_workflow_id.strip()
                    if temporal_workflow_id and temporal_workflow_id.strip()
                    else None
                ),
                raw_event_id=(
                    raw_event_id.strip() if raw_event_id and raw_event_id.strip() else None
                ),
                expires_at_utc=exp_utc,
                policy_key=clean_policy_key,
                total_count=total_count,
                created_at_utc=ts,
            )
        )

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_DEVICE_COMMAND_BATCH_STATUSES

    def transition(
        self,
        *,
        status: DeviceCommandBatchStatus,
        succeeded_count: int | None = None,
        failed_count: int | None = None,
        skipped_count: int | None = None,
        blocked_count: int | None = None,
        expired_count: int | None = None,
        cancelled_count: int | None = None,
        completed_at_utc: datetime | None = None,
    ) -> Result[DeviceCommandBatch, DomainError]:
        """Advance batch lifecycle & outcome counters while enforcing terminal immutability."""
        if self.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_ALREADY_TERMINAL",
                    message=f"DeviceCommandBatch '{self.id}' is already terminal ({self.status.value}).",
                    remediation_hint="Do not mutate terminal command batches.",
                )
            )
        next_succ = self.succeeded_count if succeeded_count is None else succeeded_count
        next_fail = self.failed_count if failed_count is None else failed_count
        next_skip = self.skipped_count if skipped_count is None else skipped_count
        next_block = self.blocked_count if blocked_count is None else blocked_count
        next_exp = self.expired_count if expired_count is None else expired_count
        next_cancel = self.cancelled_count if cancelled_count is None else cancelled_count
        counts = (next_succ, next_fail, next_skip, next_block, next_exp, next_cancel)
        if any(isinstance(c, bool) or c < 0 for c in counts) or sum(counts) > self.total_count:
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_COUNTS",
                    message="Batch outcome counts must be non-negative and sum to <= total_count.",
                    remediation_hint="Ensure outcome counts reconcile against total_count.",
                )
            )
        next_completed: datetime | None = self.completed_at_utc
        if status in TERMINAL_DEVICE_COMMAND_BATCH_STATUSES:
            if (
                completed_at_utc is None
                or completed_at_utc.tzinfo is None
                or completed_at_utc.utcoffset() is None
            ):
                return Result.fail(
                    ValidationError(
                        code="MISSING_COMPLETED_TIMESTAMP",
                        message="Terminal DeviceCommandBatch status requires an aware UTC completed_at_utc.",
                        remediation_hint="Provide an aware UTC completed_at_utc timestamp.",
                    )
                )
            next_completed = completed_at_utc.astimezone(UTC)
            if next_completed < self.created_at_utc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="completed_at_utc cannot precede created_at_utc.",
                        remediation_hint="Use monotonic UTC clock timestamps.",
                    )
                )
        return Result.ok(
            replace(
                self,
                status=status,
                succeeded_count=next_succ,
                failed_count=next_fail,
                skipped_count=next_skip,
                blocked_count=next_block,
                expired_count=next_exp,
                cancelled_count=next_cancel,
                completed_at_utc=next_completed,
            )
        )


@dataclass(frozen=True)
class DeviceCommand:
    """Durable per-meter execution record for a remote smart-meter control command."""

    id: str
    batch_id: str
    external_command_id: str
    meter_serial: str
    service_point_code: str | None = None
    account_number: str | None = None
    hes_vendor: str | None = None
    hes_connection_id: str | None = None
    hes_transport: CommandTransport | None = None
    hes_device_id: str | None = None
    hes_command_id: str | None = None
    hes_dispatch_mode: HesDispatchMode | None = None
    status: DeviceCommandStatus = DeviceCommandStatus.PENDING
    outcome_reason_code: DisconnectReasonCode | None = None
    outcome_detail: str | None = None
    rule_evaluation_json: JsonDict = field(default_factory=dict)
    late_callback_json: JsonDict | None = None
    hes_delivery_ledger_id: str | None = None
    mdm_callback_delivery_id: str | None = None
    dispatched_at_utc: datetime | None = None
    expires_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    completed_at_utc: datetime | None = None

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_DEVICE_COMMAND_STATUSES

    @classmethod
    def create(
        cls,
        *,
        batch_id: str,
        external_command_id: str,
        meter_serial: str,
        expires_at_utc: datetime,
        service_point_code: str | None = None,
        account_number: str | None = None,
        command_id: str | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        clean_batch = batch_id.strip()
        clean_ext = external_command_id.strip()
        clean_serial = meter_serial.strip()
        if not clean_batch or not clean_ext or not clean_serial:
            return Result.fail(
                ValidationError(
                    code="INVALID_DEVICE_COMMAND",
                    message="batch_id, external_command_id, and meter_serial must be non-empty.",
                    remediation_hint="Provide non-blank batch, external command, and meter serial identifiers.",
                )
            )
        if expires_at_utc.tzinfo is None or expires_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="expires_at_utc must be timezone-aware UTC.",
                    remediation_hint="Provide a timezone-aware UTC expiry timestamp.",
                )
            )
        resolved_id = (
            command_id.strip() if command_id and command_id.strip() else None
        ) or generate_id(EnergyIdPrefix.DEVICE_COMMAND)
        return Result.ok(
            cls(
                id=resolved_id,
                batch_id=clean_batch,
                external_command_id=clean_ext,
                meter_serial=clean_serial,
                service_point_code=(
                    service_point_code.strip()
                    if service_point_code and service_point_code.strip()
                    else None
                ),
                account_number=(
                    account_number.strip() if account_number and account_number.strip() else None
                ),
                expires_at_utc=expires_at_utc.astimezone(UTC),
            )
        )

    def mark_waiting_window(
        self,
        *,
        reason_code: DisconnectReasonCode,
        detail: str,
        rule_evaluation_json: JsonDict | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        if self.status not in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW):
            return Result.fail(
                ConflictError(
                    code="INVALID_COMMAND_TRANSITION",
                    message=(
                        f"DeviceCommand '{self.id}' in status '{self.status.value}' "
                        "cannot transition to WAITING_WINDOW."
                    ),
                    remediation_hint="Only PENDING or WAITING_WINDOW commands may defer for a window.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=DeviceCommandStatus.WAITING_WINDOW,
                outcome_reason_code=reason_code,
                outcome_detail=detail.strip(),
                rule_evaluation_json=(
                    dict(rule_evaluation_json)
                    if rule_evaluation_json is not None
                    else self.rule_evaluation_json
                ),
            )
        )

    def mark_dispatched_async(
        self,
        *,
        hes_vendor: str,
        hes_connection_id: str | None,
        hes_transport: CommandTransport,
        hes_device_id: str,
        hes_command_id: str,
        hes_delivery_ledger_id: str | None,
        dispatched_at_utc: datetime,
        rule_evaluation_json: JsonDict | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        if self.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_ALREADY_TERMINAL",
                    message=(
                        f"DeviceCommand '{self.id}' is already in terminal status '{self.status.value}' "
                        "and cannot be transitioned to DISPATCHED_ASYNC."
                    ),
                    remediation_hint="Record late asynchronous updates via record_late_callback().",
                )
            )
        if self.status not in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW):
            return Result.fail(
                ConflictError(
                    code="COMMAND_ALREADY_DISPATCHED",
                    message=(
                        f"DeviceCommand '{self.id}' is already in status '{self.status.value}' "
                        "and cannot be dispatched a second time."
                    ),
                    remediation_hint="Await callback or expiry rather than re-dispatching.",
                )
            )
        if dispatched_at_utc.tzinfo is None or dispatched_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="dispatched_at_utc must be timezone-aware UTC.",
                    remediation_hint="Provide a timezone-aware UTC dispatch timestamp.",
                )
            )
        clean_vendor = hes_vendor.strip().lower()
        clean_device = hes_device_id.strip()
        clean_cmd = hes_command_id.strip()
        if not clean_vendor or not clean_device or not clean_cmd:
            return Result.fail(
                ValidationError(
                    code="INVALID_HES_DISPATCH_METADATA",
                    message="hes_vendor, hes_device_id, and hes_command_id must be non-empty.",
                    remediation_hint="Supply non-blank HES vendor, device ID, and command ID.",
                )
            )
        return Result.ok(
            replace(
                self,
                hes_vendor=clean_vendor,
                hes_connection_id=(
                    hes_connection_id.strip()
                    if hes_connection_id and hes_connection_id.strip()
                    else None
                ),
                hes_transport=hes_transport,
                hes_device_id=clean_device,
                hes_command_id=clean_cmd,
                hes_dispatch_mode=HesDispatchMode.ASYNC_ACCEPTED,
                hes_delivery_ledger_id=hes_delivery_ledger_id,
                status=DeviceCommandStatus.DISPATCHED_ASYNC,
                dispatched_at_utc=dispatched_at_utc.astimezone(UTC),
                rule_evaluation_json=(
                    dict(rule_evaluation_json)
                    if rule_evaluation_json is not None
                    else self.rule_evaluation_json
                ),
            )
        )

    def mark_terminal(
        self,
        *,
        status: DeviceCommandStatus,
        reason_code: DisconnectReasonCode,
        detail: str,
        completed_at_utc: datetime,
        rule_evaluation_json: JsonDict | None = None,
        hes_dispatch_mode: HesDispatchMode | None = None,
        hes_delivery_ledger_id: str | None = None,
        hes_vendor: str | None = None,
        hes_connection_id: str | None = None,
        hes_transport: CommandTransport | None = None,
        hes_device_id: str | None = None,
        hes_command_id: str | None = None,
        dispatched_at_utc: datetime | None = None,
    ) -> Result[DeviceCommand, DomainError]:
        if self.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_ALREADY_TERMINAL",
                    message=(
                        f"DeviceCommand '{self.id}' is already in terminal status '{self.status.value}' "
                        "and is immutable."
                    ),
                    remediation_hint="Do not overwrite terminal command outcomes; audit late callbacks separately.",
                )
            )
        if status not in TERMINAL_DEVICE_COMMAND_STATUSES:
            return Result.fail(
                ValidationError(
                    code="NON_TERMINAL_STATUS",
                    message=f"Status '{status.value}' is not a terminal DeviceCommandStatus.",
                    remediation_hint="Supply SUCCEEDED, FAILED, SKIPPED, BLOCKED, EXPIRED, or CANCELLED.",
                )
            )
        if completed_at_utc.tzinfo is None or completed_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="completed_at_utc must be timezone-aware UTC.",
                    remediation_hint="Provide a timezone-aware UTC completion timestamp.",
                )
            )
        comp_utc = completed_at_utc.astimezone(UTC)
        next_dispatched = self.dispatched_at_utc
        if dispatched_at_utc is not None:
            if dispatched_at_utc.tzinfo is None or dispatched_at_utc.utcoffset() is None:
                return Result.fail(
                    ValidationError(
                        code="NAIVE_TIMESTAMP",
                        message="dispatched_at_utc must be timezone-aware UTC.",
                        remediation_hint="Provide a timezone-aware UTC dispatch timestamp.",
                    )
                )
            next_dispatched = dispatched_at_utc.astimezone(UTC)
        if next_dispatched is not None and comp_utc < next_dispatched:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="completed_at_utc cannot precede dispatched_at_utc.",
                    remediation_hint="Use monotonic UTC clock timestamps.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=status,
                outcome_reason_code=reason_code,
                outcome_detail=detail.strip(),
                completed_at_utc=comp_utc,
                hes_vendor=(
                    hes_vendor.strip().lower()
                    if hes_vendor is not None and hes_vendor.strip()
                    else self.hes_vendor
                ),
                hes_connection_id=(
                    hes_connection_id.strip()
                    if hes_connection_id is not None and hes_connection_id.strip()
                    else self.hes_connection_id
                ),
                hes_transport=hes_transport or self.hes_transport,
                hes_device_id=(
                    hes_device_id.strip()
                    if hes_device_id is not None and hes_device_id.strip()
                    else self.hes_device_id
                ),
                hes_command_id=(
                    hes_command_id.strip()
                    if hes_command_id is not None and hes_command_id.strip()
                    else self.hes_command_id
                ),
                dispatched_at_utc=next_dispatched,
                hes_dispatch_mode=hes_dispatch_mode or self.hes_dispatch_mode,
                hes_delivery_ledger_id=hes_delivery_ledger_id or self.hes_delivery_ledger_id,
                rule_evaluation_json=(
                    dict(rule_evaluation_json)
                    if rule_evaluation_json is not None
                    else self.rule_evaluation_json
                ),
            )
        )

    def record_late_callback(self, payload: JsonDict) -> DeviceCommand:
        """Audit an HES callback arriving after TTL expiry without mutating terminal status."""
        return replace(self, late_callback_json=dict(payload))
