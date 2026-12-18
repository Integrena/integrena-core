"""Pure deterministic rules engine for Credit-Driven Remote Meter Disconnection.

Zero I/O, zero database, zero HTTP, zero Temporal imports.
Handles IANA timezones, DST Spring-Forward / Fall-Back transitions, Happy Hour blackouts,
Public Holidays, Day-Before-Holiday cutoffs, Weather Moratoriums (utility-wide and feeder-scoped),
Defense-in-Depth Life-Support/Critical Consumer guards, and Fail-Closed CIS Billing checks.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from typing import Final
from zoneinfo import ZoneInfo

from energy.entities.models import (
    CalendarEventKind,
    DeviceCommandStatus,
    DisconnectReasonCode,
    MeterLifecycleStatus,
)
from energy.entities.models.disconnect import (
    DisconnectPolicy,
    HappyHourBlackout,
    UtilityCalendarEvent,
)
from seedwork import JsonDict

_MAX_LOOKAHEAD_DAYS: Final[int] = 14
_HOLIDAY_KINDS: Final[frozenset[CalendarEventKind]] = frozenset(
    {CalendarEventKind.PUBLIC_HOLIDAY, CalendarEventKind.FESTIVAL}
)
_MORATORIUM_KINDS: Final[frozenset[CalendarEventKind]] = frozenset(
    {CalendarEventKind.WEATHER_MORATORIUM, CalendarEventKind.UTILITY_BLACKOUT}
)


class WindowDecisionKind(StrEnum):
    """Outcome of evaluating regulatory disconnect window, Happy Hours, and utility calendar."""

    ALLOWED_NOW = "ALLOWED_NOW"
    DEFER_UNTIL = "DEFER_UNTIL"
    EXPIRED_BEFORE_WINDOW = "EXPIRED_BEFORE_WINDOW"


@dataclass(frozen=True)
class WindowEvaluationResult:
    """Deterministic result from ``evaluate_window_policy``."""

    decision: WindowDecisionKind
    reason_code: DisconnectReasonCode
    detail: str
    window_closes_at_utc: datetime | None = None
    next_open_utc: datetime | None = None


@dataclass(frozen=True)
class MeterBillingStatusSnapshot:
    """Live CIS/Billing status snapshot queried immediately prior to HES dispatch."""

    account_number: str
    is_paid_in_full: bool
    is_life_support: bool = False
    is_critical_infrastructure: bool = False
    has_active_dispute_or_payment_plan: bool = False
    live_check_succeeded: bool = True


@dataclass(frozen=True)
class MeterEligibilityContext:
    """Complete per-meter eligibility inputs combining canonical state and live CIS billing."""

    meter_serial: str
    meter_lifecycle_status: MeterLifecycleStatus
    has_disconnect_relay: bool
    canonical_is_life_support: bool
    canonical_is_critical_infrastructure: bool
    has_active_outage: bool
    has_hes_binding: bool
    feeder_id: str | None = None
    feeder_moratorium_name: str | None = None
    billing_snapshot: MeterBillingStatusSnapshot | None = None


@dataclass(frozen=True)
class MeterEligibilityResult:
    """Deterministic per-meter eligibility verdict with immutable rule evaluation snapshot."""

    eligible: bool
    terminal_status: DeviceCommandStatus | None
    reason_code: DisconnectReasonCode
    detail: str
    rule_snapshot: JsonDict


def _parse_hhmm(value: str) -> time:
    hh, mm = value.split(":")
    return time(hour=int(hh), minute=int(mm))


def _find_local_date_start_utc(target_date: date, tz: ZoneInfo) -> datetime:
    """Return the exact first UTC instant whose local date in ``tz`` is ``target_date``."""
    u0 = datetime(
        target_date.year, target_date.month, target_date.day, 0, 0, tzinfo=tz, fold=0
    ).astimezone(UTC)
    u1 = datetime(
        target_date.year, target_date.month, target_date.day, 0, 0, tzinfo=tz, fold=1
    ).astimezone(UTC)
    if (
        u0 == u1
        and u0.astimezone(tz).date() == target_date
        and (u0 - timedelta(seconds=1)).astimezone(tz).date() < target_date
    ):
        return u0
    lo = int((min(u0, u1) - timedelta(hours=3)).timestamp())
    hi = int((max(u0, u1) + timedelta(hours=3)).timestamp())
    while lo < hi:
        mid = (lo + hi) // 2
        if datetime.fromtimestamp(mid, tz=UTC).astimezone(tz).date() >= target_date:
            hi = mid
        else:
            lo = mid + 1
    return datetime.fromtimestamp(lo, tz=UTC)


def _local_day_utc_subspans(
    target_date: date,
    tz: ZoneInfo,
) -> tuple[tuple[datetime, datetime, timedelta], ...]:
    """Partition local date ``target_date`` into 1 or 2 monotonic constant-offset UTC subspans."""
    day_start = _find_local_date_start_utc(target_date, tz)
    day_end = _find_local_date_start_utc(target_date + timedelta(days=1), tz)
    off_start = day_start.astimezone(tz).utcoffset() or timedelta(0)
    off_end = (day_end - timedelta(seconds=1)).astimezone(tz).utcoffset() or timedelta(0)
    if off_start == off_end:
        return ((day_start, day_end, off_start),)
    lo = int(day_start.timestamp())
    hi = int(day_end.timestamp())
    while lo < hi:
        mid = (lo + hi) // 2
        mid_off = datetime.fromtimestamp(mid, tz=UTC).astimezone(tz).utcoffset() or timedelta(0)
        if mid_off != off_start:
            hi = mid
        else:
            lo = mid + 1
    trans_utc = datetime.fromtimestamp(lo, tz=UTC)
    return (
        (day_start, trans_utc, off_start),
        (trans_utc, day_end, off_end),
    )


def _merge_utc_segments(
    segments: Sequence[tuple[datetime, datetime]],
) -> tuple[tuple[datetime, datetime], ...]:
    valid = sorted((s, e) for s, e in segments if s < e)
    if not valid:
        return ()
    merged: list[tuple[datetime, datetime]] = [valid[0]]
    for seg_start, seg_end in valid[1:]:
        prev_start, prev_end = merged[-1]
        if seg_start <= prev_end:
            merged[-1] = (prev_start, max(prev_end, seg_end))
        else:
            merged.append((seg_start, seg_end))
    return tuple(merged)


def _local_interval_to_utc_segments(
    target_date: date,
    start_t: time,
    end_t: time,
    subspans: Sequence[tuple[datetime, datetime, timedelta]],
) -> tuple[tuple[datetime, datetime], ...]:
    """Project local wall-clock ``[start_t, end_t)`` onto monotonic UTC subspans of ``target_date``."""
    raw: list[tuple[datetime, datetime]] = []
    for span_start, span_end, off in subspans:
        u_start = datetime.combine(target_date, start_t, tzinfo=UTC) - off
        u_end = datetime.combine(target_date, end_t, tzinfo=UTC) - off
        clipped_start = max(span_start, u_start)
        clipped_end = min(span_end, u_end)
        if clipped_start < clipped_end:
            raw.append((clipped_start, clipped_end))
    return _merge_utc_segments(raw)


def _subtract_utc_intervals(
    base: Sequence[tuple[datetime, datetime]],
    exclusions: Sequence[tuple[datetime, datetime]],
) -> tuple[tuple[datetime, datetime], ...]:
    """Subtract exclusion intervals from base intervals, returning sorted non-empty UTC segments."""
    current: list[tuple[datetime, datetime]] = list(_merge_utc_segments(base))
    for ex_start, ex_end in _merge_utc_segments(exclusions):
        next_segs: list[tuple[datetime, datetime]] = []
        for seg_start, seg_end in current:
            if ex_end <= seg_start or ex_start >= seg_end:
                next_segs.append((seg_start, seg_end))
            else:
                if seg_start < ex_start:
                    next_segs.append((seg_start, ex_start))
                if ex_end < seg_end:
                    next_segs.append((ex_end, seg_end))
        current = next_segs
    return tuple((s, e) for s, e in current if s < e)


def _permitted_utc_segments_for_day(
    target_date: date,
    policy: DisconnectPolicy,
    calendar_events: Sequence[UtilityCalendarEvent],
    tz: ZoneInfo,
    *,
    feeder_id: str | None,
) -> tuple[tuple[datetime, datetime], ...]:
    """Compute exact, monotonic, DST-safe permitted UTC segments for local date ``target_date``."""
    if (
        _evaluate_day_block_reason(
            target_date,
            policy,
            calendar_events,
            feeder_id=feeder_id,
        )
        is not None
    ):
        return ()
    window_start = _parse_hhmm(policy.allowed_window_start_local)
    effective_end, _cutoff_code, _cutoff_detail = _effective_end_time_for_day(
        target_date,
        policy,
        calendar_events,
        feeder_id=feeder_id,
    )
    if effective_end <= window_start:
        return ()

    subspans = _local_day_utc_subspans(target_date, tz)
    base_segments = _local_interval_to_utc_segments(
        target_date, window_start, effective_end, subspans
    )
    if not base_segments:
        return ()

    blackout_segments: list[tuple[datetime, datetime]] = []
    for hh in policy.happy_hour_blackouts:
        blackout_segments.extend(
            _local_interval_to_utc_segments(
                target_date,
                _parse_hhmm(hh.start_local),
                _parse_hhmm(hh.end_local),
                subspans,
            )
        )
    return _subtract_utc_intervals(base_segments, blackout_segments)


def _matching_calendar_events(
    target_date: date,
    calendar_events: Sequence[UtilityCalendarEvent],
    *,
    feeder_id: str | None,
) -> tuple[UtilityCalendarEvent, ...]:
    matches: list[UtilityCalendarEvent] = []
    for ev in calendar_events:
        if not ev.is_active or ev.event_date != target_date:
            continue
        if ev.scope_feeder_id is None or (
            feeder_id is not None and ev.scope_feeder_id == feeder_id
        ):
            matches.append(ev)
    return tuple(matches)


def _date_has_active_holiday(
    target_date: date,
    calendar_events: Sequence[UtilityCalendarEvent],
    *,
    feeder_id: str | None,
) -> UtilityCalendarEvent | None:
    for ev in _matching_calendar_events(target_date, calendar_events, feeder_id=feeder_id):
        if ev.kind in _HOLIDAY_KINDS:
            return ev
    return None


def _date_has_active_moratorium(
    target_date: date,
    calendar_events: Sequence[UtilityCalendarEvent],
    *,
    feeder_id: str | None,
) -> UtilityCalendarEvent | None:
    for ev in _matching_calendar_events(target_date, calendar_events, feeder_id=feeder_id):
        if ev.kind in _MORATORIUM_KINDS:
            return ev
    return None


def _effective_end_time_for_day(
    target_date: date,
    policy: DisconnectPolicy,
    calendar_events: Sequence[UtilityCalendarEvent],
    *,
    feeder_id: str | None,
) -> tuple[time, DisconnectReasonCode | None, str | None]:
    """Resolve the effective local cutoff time for a day (applying Friday & day-before-holiday cutoffs)."""
    base_end = _parse_hhmm(policy.allowed_window_end_local)
    cutoff_time = _parse_hhmm(policy.friday_cutoff_local) if policy.friday_cutoff_local else None

    if policy.block_day_before_holiday:
        tomorrow_holiday = _date_has_active_holiday(
            target_date + timedelta(days=1),
            calendar_events,
            feeder_id=feeder_id,
        )
        if tomorrow_holiday is not None:
            if cutoff_time is not None and cutoff_time < base_end:
                return (
                    cutoff_time,
                    DisconnectReasonCode.DAY_BEFORE_HOLIDAY_BLOCKED,
                    f"Day before holiday '{tomorrow_holiday.name}': cutoff at {policy.friday_cutoff_local}.",
                )
            return (
                _parse_hhmm(policy.allowed_window_start_local),
                DisconnectReasonCode.DAY_BEFORE_HOLIDAY_BLOCKED,
                f"Day before holiday '{tomorrow_holiday.name}': disconnects blocked.",
            )

    if target_date.weekday() == 4 and cutoff_time is not None and cutoff_time < base_end:
        return (
            cutoff_time,
            DisconnectReasonCode.OUTSIDE_ALLOWED_WINDOW,
            f"Friday early cutoff at {policy.friday_cutoff_local}.",
        )

    return base_end, None, None


def _find_matching_happy_hour(
    local_time_val: time,
    blackouts: Sequence[HappyHourBlackout],
) -> HappyHourBlackout | None:
    for hh in blackouts:
        if _parse_hhmm(hh.start_local) <= local_time_val < _parse_hhmm(hh.end_local):
            return hh
    return None


def _evaluate_day_block_reason(
    target_date: date,
    policy: DisconnectPolicy,
    calendar_events: Sequence[UtilityCalendarEvent],
    *,
    feeder_id: str | None,
) -> tuple[DisconnectReasonCode, str] | None:
    if policy.block_moratoriums:
        moratorium = _date_has_active_moratorium(
            target_date,
            calendar_events,
            feeder_id=feeder_id,
        )
        if moratorium is not None:
            return (
                DisconnectReasonCode.MORATORIUM_BLOCKED,
                f"Active moratorium '{moratorium.name}' on {target_date.isoformat()}.",
            )
    if policy.block_holidays:
        holiday = _date_has_active_holiday(
            target_date,
            calendar_events,
            feeder_id=feeder_id,
        )
        if holiday is not None:
            return (
                DisconnectReasonCode.PUBLIC_HOLIDAY_BLOCKED,
                f"Public holiday '{holiday.name}' on {target_date.isoformat()}.",
            )
    if target_date.weekday() not in policy.allowed_weekdays:
        return (
            DisconnectReasonCode.WEEKEND_BLOCKED,
            f"Day {target_date.strftime('%A')} ({target_date.isoformat()}) is outside allowed_weekdays.",
        )
    return None


def _find_next_open_window_utc(
    after_utc: datetime,
    policy: DisconnectPolicy,
    calendar_events: Sequence[UtilityCalendarEvent],
    tz: ZoneInfo,
    *,
    feeder_id: str | None,
    max_lookahead_days: int = _MAX_LOOKAHEAD_DAYS,
) -> datetime | None:
    """Scan local calendar days forward up to ``max_lookahead_days`` to find the next permitted UTC instant."""
    start_local = after_utc.astimezone(tz)
    for day_offset in range(max_lookahead_days + 1):
        candidate_date = start_local.date() + timedelta(days=day_offset)
        segments = _permitted_utc_segments_for_day(
            candidate_date,
            policy,
            calendar_events,
            tz,
            feeder_id=feeder_id,
        )
        for seg_start_utc, seg_end_utc in segments:
            if seg_end_utc <= after_utc:
                continue
            if seg_start_utc > after_utc:
                return seg_start_utc
            return after_utc
    return None


def evaluate_window_policy(
    *,
    now_utc: datetime,
    policy: DisconnectPolicy,
    calendar_events: Sequence[UtilityCalendarEvent],
    expires_at_utc: datetime,
    feeder_id: str | None = None,
) -> WindowEvaluationResult:
    """Deterministically evaluate whether a disconnect may execute at ``now_utc`` or must defer."""
    if now_utc.tzinfo is None or now_utc.utcoffset() is None:
        raise ValueError("now_utc must be timezone-aware UTC")
    if expires_at_utc.tzinfo is None or expires_at_utc.utcoffset() is None:
        raise ValueError("expires_at_utc must be timezone-aware UTC")

    utc_now = now_utc.astimezone(UTC)
    utc_exp = expires_at_utc.astimezone(UTC)
    if utc_now >= utc_exp:
        return WindowEvaluationResult(
            decision=WindowDecisionKind.EXPIRED_BEFORE_WINDOW,
            reason_code=DisconnectReasonCode.EXPIRED_BEFORE_WINDOW,
            detail="Command batch has already reached expires_at_utc before window open.",
        )

    tz = ZoneInfo(policy.iana_timezone)
    local_now = utc_now.astimezone(tz)
    local_date = local_now.date()
    local_clock = time(hour=local_now.hour, minute=local_now.minute, second=local_now.second)

    today_segments = _permitted_utc_segments_for_day(
        local_date,
        policy,
        calendar_events,
        tz,
        feeder_id=feeder_id,
    )
    for seg_start_utc, seg_end_utc in today_segments:
        if seg_start_utc <= utc_now < seg_end_utc:
            closes_local = seg_end_utc.astimezone(tz)
            return WindowEvaluationResult(
                decision=WindowDecisionKind.ALLOWED_NOW,
                reason_code=DisconnectReasonCode.ALLOWED_NOW,
                detail=(
                    f"Permitted at {local_now.strftime('%Y-%m-%d %H:%M')} {policy.iana_timezone} "
                    f"until {closes_local.strftime('%H:%M')}."
                ),
                window_closes_at_utc=seg_end_utc,
            )

    block_reason: tuple[DisconnectReasonCode, str] | None = _evaluate_day_block_reason(
        local_date,
        policy,
        calendar_events,
        feeder_id=feeder_id,
    )
    window_start = _parse_hhmm(policy.allowed_window_start_local)
    effective_end, cutoff_code, cutoff_detail = _effective_end_time_for_day(
        local_date,
        policy,
        calendar_events,
        feeder_id=feeder_id,
    )

    if block_reason is None:
        if effective_end <= window_start:
            block_reason = (
                cutoff_code or DisconnectReasonCode.OUTSIDE_ALLOWED_WINDOW,
                cutoff_detail or "No disconnect window available today.",
            )
        elif local_clock < window_start:
            block_reason = (
                DisconnectReasonCode.OUTSIDE_ALLOWED_WINDOW,
                f"Local time {local_now.strftime('%H:%M')} is before allowed window start {policy.allowed_window_start_local}.",
            )
        elif local_clock >= effective_end:
            block_reason = (
                cutoff_code or DisconnectReasonCode.OUTSIDE_ALLOWED_WINDOW,
                cutoff_detail
                or f"Local time {local_now.strftime('%H:%M')} is at/after cutoff {effective_end.strftime('%H:%M')}.",
            )
        else:
            hh = _find_matching_happy_hour(local_clock, policy.happy_hour_blackouts)
            if hh is not None:
                block_reason = (
                    DisconnectReasonCode.HAPPY_HOUR_BLACKOUT,
                    f"Blocked by Happy Hour '{hh.label}' ({hh.start_local}-{hh.end_local} {policy.iana_timezone}).",
                )
            else:
                block_reason = (
                    DisconnectReasonCode.OUTSIDE_ALLOWED_WINDOW,
                    f"Local time {local_now.strftime('%H:%M')} is outside permitted disconnect segments.",
                )

    reason_code, detail = block_reason
    ttl_horizon_days = (utc_exp.astimezone(tz).date() - local_date).days + 1
    max_lookahead_days = min(366, max(_MAX_LOOKAHEAD_DAYS, ttl_horizon_days))
    next_open = _find_next_open_window_utc(
        utc_now,
        policy,
        calendar_events,
        tz,
        feeder_id=feeder_id,
        max_lookahead_days=max_lookahead_days,
    )
    if next_open is None or next_open >= utc_exp:
        return WindowEvaluationResult(
            decision=WindowDecisionKind.EXPIRED_BEFORE_WINDOW,
            reason_code=DisconnectReasonCode.EXPIRED_BEFORE_WINDOW,
            detail=f"{detail} Next permitted window exceeds expires_at_utc ({utc_exp.isoformat()}).",
            next_open_utc=next_open,
        )
    return WindowEvaluationResult(
        decision=WindowDecisionKind.DEFER_UNTIL,
        reason_code=reason_code,
        detail=detail,
        next_open_utc=next_open,
    )


def evaluate_meter_eligibility(
    *,
    context: MeterEligibilityContext,
    policy: DisconnectPolicy,
) -> MeterEligibilityResult:
    """Deterministically evaluate per-meter safety, billing, grid, and hardware eligibility.

    Enforces Defense-in-Depth OR logic for life-support & critical consumers, and strict
    Fail-Closed behavior when ``policy.require_payment_recheck`` is enabled and CIS fails.
    """
    billing = context.billing_snapshot
    verified_billing = billing if (billing is not None and billing.live_check_succeeded) else None
    live_life_support = verified_billing.is_life_support if verified_billing else False
    live_critical = verified_billing.is_critical_infrastructure if verified_billing else False
    effective_life_support = context.canonical_is_life_support or live_life_support
    effective_critical = context.canonical_is_critical_infrastructure or live_critical

    snapshot: JsonDict = {
        "meter_serial": context.meter_serial,
        "policy_key": policy.policy_key,
        "effective_life_support": effective_life_support,
        "effective_critical_infrastructure": effective_critical,
        "has_active_outage": context.has_active_outage,
        "has_hes_binding": context.has_hes_binding,
        "has_disconnect_relay": context.has_disconnect_relay,
        "meter_lifecycle_status": context.meter_lifecycle_status.value,
        "feeder_id": context.feeder_id,
        "feeder_moratorium_name": context.feeder_moratorium_name,
        "billing_live_check_succeeded": verified_billing is not None,
        "billing_paid_in_full": verified_billing.is_paid_in_full if verified_billing else None,
        "billing_active_dispute": (
            verified_billing.has_active_dispute_or_payment_plan if verified_billing else None
        ),
    }

    if policy.block_life_support and effective_life_support:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.BLOCKED,
            reason_code=DisconnectReasonCode.BLOCKED_LIFE_SUPPORT,
            detail="Safety block: consumer is flagged as life-support / medically vulnerable.",
            rule_snapshot=snapshot,
        )

    if policy.block_critical_consumers and effective_critical:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.BLOCKED,
            reason_code=DisconnectReasonCode.BLOCKED_CRITICAL_CONSUMER,
            detail="Safety block: consumer is flagged as critical infrastructure.",
            rule_snapshot=snapshot,
        )

    if policy.block_moratoriums and context.feeder_moratorium_name:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.BLOCKED,
            reason_code=DisconnectReasonCode.BLOCKED_FEEDER_MORATORIUM,
            detail=(
                f"Blocked by active feeder moratorium '{context.feeder_moratorium_name}' "
                f"on feeder '{context.feeder_id}'."
            ),
            rule_snapshot=snapshot,
        )

    if policy.require_payment_recheck and verified_billing is None:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.FAILED,
            reason_code=DisconnectReasonCode.FAILED_CIS_UNAVAILABLE,
            detail="Fail-closed safety block: live CIS payment/safety check unavailable.",
            rule_snapshot=snapshot,
        )

    if (
        policy.block_active_dispute
        and verified_billing is not None
        and verified_billing.has_active_dispute_or_payment_plan
    ):
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.BLOCKED,
            reason_code=DisconnectReasonCode.BLOCKED_ACTIVE_DISPUTE,
            detail="Blocked: consumer has an active billing dispute or payment arrangement.",
            rule_snapshot=snapshot,
        )

    if (
        policy.require_payment_recheck
        and verified_billing is not None
        and verified_billing.is_paid_in_full
    ):
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.SKIPPED,
            reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
            detail="Skipped: live CIS billing check confirmed payment has been received.",
            rule_snapshot=snapshot,
        )

    if context.meter_lifecycle_status is MeterLifecycleStatus.DISCONNECTED:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.SKIPPED,
            reason_code=DisconnectReasonCode.SKIPPED_ALREADY_DISCONNECTED,
            detail="Skipped: meter is already in DISCONNECTED lifecycle state.",
            rule_snapshot=snapshot,
        )

    if context.meter_lifecycle_status is not MeterLifecycleStatus.ENERGIZED:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.SKIPPED,
            reason_code=DisconnectReasonCode.SKIPPED_METER_NOT_ENERGIZED,
            detail=(
                f"Skipped: meter lifecycle status is '{context.meter_lifecycle_status.value}' "
                "(only ENERGIZED meters may be remotely disconnected)."
            ),
            rule_snapshot=snapshot,
        )

    if policy.block_active_outage and context.has_active_outage:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.BLOCKED,
            reason_code=DisconnectReasonCode.BLOCKED_ACTIVE_OUTAGE,
            detail="Blocked: meter or upstream feeder has an active open/escalated outage.",
            rule_snapshot=snapshot,
        )

    if not context.has_hes_binding:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.FAILED,
            reason_code=DisconnectReasonCode.FAILED_NO_HES_BINDING,
            detail="Failed: meter has no active MeterHesBinding route.",
            rule_snapshot=snapshot,
        )

    if not context.has_disconnect_relay:
        return MeterEligibilityResult(
            eligible=False,
            terminal_status=DeviceCommandStatus.FAILED,
            reason_code=DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY,
            detail="Failed: meter hardware lacks a remote disconnect contactor relay.",
            rule_snapshot=snapshot,
        )

    return MeterEligibilityResult(
        eligible=True,
        terminal_status=None,
        reason_code=DisconnectReasonCode.ELIGIBLE,
        detail="Eligible for remote disconnection.",
        rule_snapshot=snapshot,
    )
