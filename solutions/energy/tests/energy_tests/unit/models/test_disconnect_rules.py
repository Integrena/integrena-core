"""Pure deterministic unit tests (zero mocks) for Remote Disconnect Rules Engine."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from energy.entities.models import (
    CalendarEventKind,
    CommandTransport,
    DeviceCommand,
    DeviceCommandStatus,
    DisconnectPolicy,
    DisconnectReasonCode,
    HappyHourBlackout,
    MeterLifecycleStatus,
    UtilityCalendarEvent,
)
from energy.logic.rules import (
    MeterBillingStatusSnapshot,
    MeterEligibilityContext,
    WindowDecisionKind,
    evaluate_meter_eligibility,
    evaluate_window_policy,
)


def _policy(
    *,
    tz: str = "Asia/Kolkata",
    happy_hours: tuple[HappyHourBlackout, ...] = (),
    friday_cutoff: str | None = "13:00",
    block_day_before_holiday: bool = True,
) -> DisconnectPolicy:
    return DisconnectPolicy.create(
        iana_timezone=tz,
        allowed_weekdays=(0, 1, 2, 3, 4),
        allowed_window_start_local="09:00",
        allowed_window_end_local="16:00",
        friday_cutoff_local=friday_cutoff,
        happy_hour_blackouts=happy_hours,
        block_day_before_holiday=block_day_before_holiday,
    ).unwrap()


def _base_eligibility_context(
    *,
    canonical_life_support: bool = False,
    canonical_critical: bool = False,
    has_outage: bool = False,
    has_hes_binding: bool = True,
    has_disconnect_relay: bool = True,
    meter_status: MeterLifecycleStatus = MeterLifecycleStatus.ENERGIZED,
    feeder_moratorium_name: str | None = None,
    billing: MeterBillingStatusSnapshot | None = None,
) -> MeterEligibilityContext:
    default_billing = MeterBillingStatusSnapshot(
        account_number="ACC-1001",
        is_paid_in_full=False,
        live_check_succeeded=True,
    )
    return MeterEligibilityContext(
        meter_serial="MTR-9001",
        meter_lifecycle_status=meter_status,
        has_disconnect_relay=has_disconnect_relay,
        canonical_is_life_support=canonical_life_support,
        canonical_is_critical_infrastructure=canonical_critical,
        has_active_outage=has_outage,
        has_hes_binding=has_hes_binding,
        feeder_id="FDR-01",
        feeder_moratorium_name=feeder_moratorium_name,
        billing_snapshot=default_billing if billing is None else billing,
    )


def test_window_allows_weekday_inside_window_in_ist() -> None:
    policy = _policy(tz="Asia/Kolkata")
    ist = ZoneInfo("Asia/Kolkata")
    # Wednesday 2026-07-15 10:30 IST
    now_utc = datetime(2026, 7, 15, 10, 30, tzinfo=ist).astimezone(UTC)
    res = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=(),
        expires_at_utc=now_utc + timedelta(hours=6),
    )
    assert res.decision is WindowDecisionKind.ALLOWED_NOW
    assert res.reason_code is DisconnectReasonCode.ALLOWED_NOW
    assert res.window_closes_at_utc == datetime(2026, 7, 15, 16, 0, tzinfo=ist).astimezone(UTC)


def test_window_defers_during_happy_hour_blackout_until_blackout_ends() -> None:
    hh = HappyHourBlackout.create(
        start_local="13:00",
        end_local="14:00",
        label="Midday Peak Happy Hour",
    ).unwrap()
    policy = _policy(tz="Asia/Kolkata", happy_hours=(hh,))
    ist = ZoneInfo("Asia/Kolkata")
    now_utc = datetime(2026, 7, 15, 13, 15, tzinfo=ist).astimezone(UTC)

    res = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=(),
        expires_at_utc=now_utc + timedelta(hours=4),
    )
    assert res.decision is WindowDecisionKind.DEFER_UNTIL
    assert res.reason_code is DisconnectReasonCode.HAPPY_HOUR_BLACKOUT
    assert res.next_open_utc == datetime(2026, 7, 15, 14, 0, tzinfo=ist).astimezone(UTC)


def test_window_defers_on_public_holiday_until_next_business_day() -> None:
    policy = _policy(tz="Asia/Kolkata")
    ist = ZoneInfo("Asia/Kolkata")
    holiday = UtilityCalendarEvent.create(
        event_date=date(2026, 8, 15),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="Independence Day",
    ).unwrap()
    # 2026-08-15 is Saturday; pick a Wednesday holiday 2026-07-15 instead
    wed_holiday = UtilityCalendarEvent.create(
        event_date=date(2026, 7, 15),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="Midweek Utility Holiday",
    ).unwrap()
    now_utc = datetime(2026, 7, 15, 10, 0, tzinfo=ist).astimezone(UTC)

    res = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=(holiday, wed_holiday),
        expires_at_utc=now_utc + timedelta(hours=36),
    )
    assert res.decision is WindowDecisionKind.DEFER_UNTIL
    assert res.reason_code is DisconnectReasonCode.PUBLIC_HOLIDAY_BLOCKED
    assert res.next_open_utc == datetime(2026, 7, 16, 9, 0, tzinfo=ist).astimezone(UTC)


def test_window_applies_day_before_holiday_cutoff() -> None:
    policy = _policy(tz="Asia/Kolkata", friday_cutoff="13:00", block_day_before_holiday=True)
    ist = ZoneInfo("Asia/Kolkata")
    thu_holiday = UtilityCalendarEvent.create(
        event_date=date(2026, 7, 16),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="State Holiday",
    ).unwrap()
    # Wednesday 14:00 (after 13:00 day-before-holiday cutoff); Thursday is holiday -> Friday 09:00
    now_utc = datetime(2026, 7, 15, 14, 0, tzinfo=ist).astimezone(UTC)

    res = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=(thu_holiday,),
        expires_at_utc=now_utc + timedelta(hours=72),
    )
    assert res.decision is WindowDecisionKind.DEFER_UNTIL
    assert res.reason_code is DisconnectReasonCode.DAY_BEFORE_HOLIDAY_BLOCKED
    assert res.next_open_utc == datetime(2026, 7, 17, 9, 0, tzinfo=ist).astimezone(UTC)


def test_window_returns_expired_before_window_when_ttl_shorter_than_weekend() -> None:
    policy = _policy(tz="Asia/Kolkata")
    ist = ZoneInfo("Asia/Kolkata")
    # Saturday 10:00 IST with only 4 hours TTL -> cannot reach Monday 09:00
    now_utc = datetime(2026, 7, 18, 10, 0, tzinfo=ist).astimezone(UTC)

    res = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=(),
        expires_at_utc=now_utc + timedelta(hours=4),
    )
    assert res.decision is WindowDecisionKind.EXPIRED_BEFORE_WINDOW
    assert res.reason_code is DisconnectReasonCode.EXPIRED_BEFORE_WINDOW


def test_window_feeder_moratorium_does_not_block_other_feeders() -> None:
    policy = _policy(tz="Asia/Kolkata")
    ist = ZoneInfo("Asia/Kolkata")
    feeder_a_moratorium = UtilityCalendarEvent.create(
        event_date=date(2026, 7, 15),
        kind=CalendarEventKind.WEATHER_MORATORIUM,
        name="Heatwave Feeder A",
        scope_feeder_id="FDR-A",
    ).unwrap()
    now_utc = datetime(2026, 7, 15, 10, 0, tzinfo=ist).astimezone(UTC)

    res_a = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=(feeder_a_moratorium,),
        expires_at_utc=now_utc + timedelta(hours=48),
        feeder_id="FDR-A",
    )
    res_b = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=(feeder_a_moratorium,),
        expires_at_utc=now_utc + timedelta(hours=48),
        feeder_id="FDR-B",
    )
    assert res_a.decision is WindowDecisionKind.DEFER_UNTIL
    assert res_a.reason_code is DisconnectReasonCode.MORATORIUM_BLOCKED
    assert res_b.decision is WindowDecisionKind.ALLOWED_NOW


def test_window_handles_us_dst_spring_forward_and_fall_back_safely() -> None:
    chi = ZoneInfo("America/Chicago")
    policy = _policy(tz="America/Chicago")
    # 2026-03-08 is US Spring-Forward Sunday -> next open is Monday 2026-03-09 09:00 CDT (UTC-5)
    spring_sun = datetime(2026, 3, 8, 12, 0, tzinfo=chi).astimezone(UTC)
    spring_res = evaluate_window_policy(
        now_utc=spring_sun,
        policy=policy,
        calendar_events=(),
        expires_at_utc=spring_sun + timedelta(hours=48),
    )
    assert spring_res.decision is WindowDecisionKind.DEFER_UNTIL
    assert spring_res.next_open_utc == datetime(2026, 3, 9, 9, 0, tzinfo=chi).astimezone(UTC)

    # 2026-11-01 is US Fall-Back Sunday -> next open is Monday 2026-11-02 09:00 CST (UTC-6)
    fall_sun = datetime(2026, 11, 1, 1, 30, tzinfo=chi, fold=1).astimezone(UTC)
    fall_res = evaluate_window_policy(
        now_utc=fall_sun,
        policy=policy,
        calendar_events=(),
        expires_at_utc=fall_sun + timedelta(hours=48),
    )
    assert fall_res.decision is WindowDecisionKind.DEFER_UNTIL
    assert fall_res.next_open_utc == datetime(2026, 11, 2, 9, 0, tzinfo=chi).astimezone(UTC)


def test_eligibility_blocks_life_support_from_either_canonical_or_live_cis() -> None:
    policy = _policy()
    res_canonical = evaluate_meter_eligibility(
        context=_base_eligibility_context(canonical_life_support=True),
        policy=policy,
    )
    res_live = evaluate_meter_eligibility(
        context=_base_eligibility_context(
            billing=MeterBillingStatusSnapshot(
                account_number="ACC-1",
                is_paid_in_full=False,
                is_life_support=True,
                live_check_succeeded=True,
            )
        ),
        policy=policy,
    )
    assert not res_canonical.eligible
    assert res_canonical.terminal_status is DeviceCommandStatus.BLOCKED
    assert res_canonical.reason_code is DisconnectReasonCode.BLOCKED_LIFE_SUPPORT
    assert not res_live.eligible
    assert res_live.reason_code is DisconnectReasonCode.BLOCKED_LIFE_SUPPORT


def test_eligibility_fails_closed_when_cis_billing_check_unavailable() -> None:
    policy = _policy()
    res = evaluate_meter_eligibility(
        context=_base_eligibility_context(
            billing=MeterBillingStatusSnapshot(
                account_number="ACC-1",
                is_paid_in_full=False,
                live_check_succeeded=False,
            )
        ),
        policy=policy,
    )
    assert not res.eligible
    assert res.terminal_status is DeviceCommandStatus.FAILED
    assert res.reason_code is DisconnectReasonCode.FAILED_CIS_UNAVAILABLE


def test_eligibility_skips_paid_and_blocks_outage_and_approves_eligible() -> None:
    policy = _policy()
    paid_res = evaluate_meter_eligibility(
        context=_base_eligibility_context(
            billing=MeterBillingStatusSnapshot(
                account_number="ACC-1",
                is_paid_in_full=True,
                live_check_succeeded=True,
            )
        ),
        policy=policy,
    )
    outage_res = evaluate_meter_eligibility(
        context=_base_eligibility_context(has_outage=True),
        policy=policy,
    )
    no_relay_res = evaluate_meter_eligibility(
        context=_base_eligibility_context(has_disconnect_relay=False),
        policy=policy,
    )
    ok_res = evaluate_meter_eligibility(
        context=_base_eligibility_context(),
        policy=policy,
    )

    assert paid_res.terminal_status is DeviceCommandStatus.SKIPPED
    assert paid_res.reason_code is DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED
    assert outage_res.terminal_status is DeviceCommandStatus.BLOCKED
    assert outage_res.reason_code is DisconnectReasonCode.BLOCKED_ACTIVE_OUTAGE
    assert no_relay_res.terminal_status is DeviceCommandStatus.FAILED
    assert no_relay_res.reason_code is DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY
    assert ok_res.eligible
    assert ok_res.reason_code is DisconnectReasonCode.ELIGIBLE


def test_window_dst_spring_forward_gap_and_fall_back_repeated_hour_are_monotonic() -> None:
    chi = ZoneInfo("America/Chicago")

    # 1) US Spring-Forward Sunday (2026-03-08): 02:00 CST -> 03:00 CDT at 08:00 UTC.
    # Happy Hour 01:30-02:30 crosses the non-existent 02:00-02:59 gap.
    sf_hh = HappyHourBlackout.create(
        start_local="01:30",
        end_local="02:30",
        label="DST Spring Gap Happy Hour",
    ).unwrap()
    sf_policy = DisconnectPolicy.create(
        iana_timezone="America/Chicago",
        allowed_weekdays=(0, 1, 2, 3, 4, 5, 6),
        allowed_window_start_local="01:00",
        allowed_window_end_local="16:00",
        friday_cutoff_local=None,
        happy_hour_blackouts=(sf_hh,),
    ).unwrap()
    sf_now = datetime(2026, 3, 8, 7, 45, tzinfo=UTC)  # 01:45 CST (inside Happy Hour)
    sf_res = evaluate_window_policy(
        now_utc=sf_now,
        policy=sf_policy,
        calendar_events=(),
        expires_at_utc=sf_now + timedelta(hours=12),
    )
    assert sf_res.decision is WindowDecisionKind.DEFER_UNTIL
    assert sf_res.next_open_utc == datetime(2026, 3, 8, 8, 0, tzinfo=UTC)  # 03:00 CDT
    # Re-evaluating at next_open_utc MUST immediately succeed with window_closes > now
    sf_recheck = evaluate_window_policy(
        now_utc=sf_res.next_open_utc,
        policy=sf_policy,
        calendar_events=(),
        expires_at_utc=sf_now + timedelta(hours=12),
    )
    assert sf_recheck.decision is WindowDecisionKind.ALLOWED_NOW
    assert sf_recheck.window_closes_at_utc is not None
    assert sf_recheck.window_closes_at_utc > sf_res.next_open_utc

    # 2) US Fall-Back Sunday (2026-11-01): 01:00-01:59 repeats at 06:00-06:59 UTC (CDT) and 07:00-07:59 UTC (CST).
    fb_hh = HappyHourBlackout.create(
        start_local="01:15",
        end_local="01:45",
        label="DST Fall Repeated Happy Hour",
    ).unwrap()
    fb_policy = DisconnectPolicy.create(
        iana_timezone="America/Chicago",
        allowed_weekdays=(0, 1, 2, 3, 4, 5, 6),
        allowed_window_start_local="00:30",
        allowed_window_end_local="04:00",
        friday_cutoff_local=None,
        happy_hour_blackouts=(fb_hh,),
    ).unwrap()
    # At 07:00 UTC (01:00 CST, fold=1): allowed until 07:15 UTC (second Happy Hour start)
    fb_open = datetime(2026, 11, 1, 7, 0, tzinfo=UTC)
    fb_open_res = evaluate_window_policy(
        now_utc=fb_open,
        policy=fb_policy,
        calendar_events=(),
        expires_at_utc=fb_open + timedelta(hours=6),
    )
    assert fb_open_res.decision is WindowDecisionKind.ALLOWED_NOW
    assert fb_open_res.window_closes_at_utc == datetime(2026, 11, 1, 7, 15, tzinfo=UTC)

    # At 07:30 UTC (01:30 CST, fold=1): blocked by second Happy Hour -> defers to 07:45 UTC
    fb_blocked = datetime(2026, 11, 1, 7, 30, tzinfo=UTC)
    fb_blocked_res = evaluate_window_policy(
        now_utc=fb_blocked,
        policy=fb_policy,
        calendar_events=(),
        expires_at_utc=fb_blocked + timedelta(hours=6),
    )
    assert fb_blocked_res.decision is WindowDecisionKind.DEFER_UNTIL
    assert fb_blocked_res.next_open_utc == datetime(2026, 11, 1, 7, 45, tzinfo=UTC)
    assert fb_blocked_res.next_open_utc.astimezone(chi).hour == 1
    assert fb_blocked_res.next_open_utc.astimezone(chi).minute == 45


def test_eligibility_rejects_non_energized_meters_and_ignores_unverified_billing_fields() -> None:
    policy = DisconnectPolicy.create(
        iana_timezone="Asia/Kolkata",
        require_payment_recheck=False,
        block_active_dispute=True,
    ).unwrap()
    for non_energized in (
        MeterLifecycleStatus.IN_STOCK,
        MeterLifecycleStatus.INSTALLED,
        MeterLifecycleStatus.REMOVED,
        MeterLifecycleStatus.RETIRED,
    ):
        res = evaluate_meter_eligibility(
            context=_base_eligibility_context(meter_status=non_energized),
            policy=policy,
        )
        assert not res.eligible
        assert res.terminal_status is DeviceCommandStatus.SKIPPED
        assert res.reason_code is DisconnectReasonCode.SKIPPED_METER_NOT_ENERGIZED

    # Unverified billing snapshot must not leak paid/dispute values or trigger dispute block
    unverified_res = evaluate_meter_eligibility(
        context=_base_eligibility_context(
            billing=MeterBillingStatusSnapshot(
                account_number="ACC-1",
                is_paid_in_full=True,
                has_active_dispute_or_payment_plan=True,
                live_check_succeeded=False,
            )
        ),
        policy=policy,
    )
    assert unverified_res.eligible
    assert unverified_res.rule_snapshot["billing_live_check_succeeded"] is False
    assert unverified_res.rule_snapshot["billing_paid_in_full"] is None
    assert unverified_res.rule_snapshot["billing_active_dispute"] is None


def test_disconnect_policy_rejects_bool_weekdays_and_device_command_terminal_is_immutable() -> None:
    bad_policy = DisconnectPolicy.create(allowed_weekdays=(True, 1, 2))
    assert bad_policy.is_err and bad_policy.unwrap_err().code == "INVALID_ALLOWED_WEEKDAYS"

    now = datetime(2026, 7, 15, 10, 0, tzinfo=UTC)
    cmd = DeviceCommand.create(
        batch_id="ig_cmb_1",
        external_command_id="EXT-1",
        meter_serial="MTR-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    dispatched = cmd.mark_dispatched_async(
        hes_vendor="Landis_Gyr",
        hes_connection_id="ig_con_1",
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-1",
        hes_command_id="HES-1",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now,
    ).unwrap()
    assert dispatched.hes_vendor == "landis_gyr"

    terminal = dispatched.mark_terminal(
        status=DeviceCommandStatus.SUCCEEDED,
        reason_code=DisconnectReasonCode.HES_DISCONNECTED,
        detail="Opened.",
        completed_at_utc=now + timedelta(seconds=10),
    ).unwrap()
    re_terminal = terminal.mark_terminal(
        status=DeviceCommandStatus.FAILED,
        reason_code=DisconnectReasonCode.FAILED_RELAY_FAULT,
        detail="Late overwrite attempt.",
        completed_at_utc=now + timedelta(seconds=20),
    )
    re_dispatch = terminal.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id=None,
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-1",
        hes_command_id="HES-2",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now + timedelta(seconds=20),
    )
    assert re_terminal.is_err and re_terminal.unwrap_err().code == "COMMAND_ALREADY_TERMINAL"
    assert re_dispatch.is_err and re_dispatch.unwrap_err().code == "COMMAND_ALREADY_TERMINAL"
