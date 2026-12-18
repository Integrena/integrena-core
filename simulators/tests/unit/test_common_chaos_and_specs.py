"""Pure unit tests for ChaosEngine, MeterFleetSpec, IdempotencyTracker, HTTP helpers, and DST specs."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import HesVendor
from simulators.common import (
    AsgiHttpClientAdapter,
    ChaosEngine,
    ChaosPolicy,
    ErrorInjectionProfile,
    FaultMode,
    IdempotencyTracker,
    IntervalGenerationSpec,
    MeterFleetSpec,
    build_meter_fleet,
    deterministic_kwh,
    evaluate_rest_chaos_response,
    find_dst_transition_local_times,
    iter_local_dst_day_timestamps,
    iter_utc_interval_timestamps,
    parse_iso_utc,
    parse_json_object,
    parse_non_negative_int,
    resolve_dst_injection_times,
    validate_bronze_prefix,
    validate_safe_key_segment,
)


def _is_nonexistent_local(naive_dt: datetime, tz: ZoneInfo) -> bool:
    utc_0 = naive_dt.replace(tzinfo=tz, fold=0).astimezone(UTC)
    return utc_0.astimezone(tz).replace(tzinfo=None) != naive_dt


def _is_ambiguous_local(naive_dt: datetime, tz: ZoneInfo) -> bool:
    off_0 = naive_dt.replace(tzinfo=tz, fold=0).utcoffset()
    off_1 = naive_dt.replace(tzinfo=tz, fold=1).utcoffset()
    return off_0 != off_1


@pytest.mark.unit
def test_chaos_engine_executes_scripted_sequence_deterministically() -> None:
    policy = ChaosPolicy(
        retry_after_seconds=45,
        scripted_sequence=(
            FaultMode.RATE_LIMIT_429,
            FaultMode.UNAVAILABLE_503,
            FaultMode.VENDOR_ERROR,
            FaultMode.MALFORMED_BODY,
            FaultMode.ALLOW,
        ),
    )
    engine = ChaosEngine(policy)

    d1, d2, d3, d4, d5 = (engine.evaluate() for _ in range(5))

    assert d1.mode is FaultMode.RATE_LIMIT_429
    assert d1.http_status == 429
    assert d1.retry_after_seconds == 45
    assert d2.mode is FaultMode.UNAVAILABLE_503
    assert d2.http_status == 503
    assert d3.mode is FaultMode.VENDOR_ERROR
    assert d4.mode is FaultMode.MALFORMED_BODY
    assert d5.mode is FaultMode.ALLOW
    assert engine.total_calls == 5
    counts = engine.snapshot_counts()
    assert counts["RATE_LIMIT_429"] == 1
    assert counts["ALLOW"] == 1


@pytest.mark.unit
def test_chaos_engine_samples_all_configured_probabilistic_modes() -> None:
    engine = ChaosEngine(
        ChaosPolicy(
            seed=7,
            rate_limit_probability=0.25,
            unavailable_probability=0.25,
            vendor_error_probability=0.25,
            malformed_body_probability=0.25,
        )
    )
    seen = {engine.evaluate().mode for _ in range(40)}
    assert seen == {
        FaultMode.RATE_LIMIT_429,
        FaultMode.UNAVAILABLE_503,
        FaultMode.VENDOR_ERROR,
        FaultMode.MALFORMED_BODY,
    }


@pytest.mark.unit
def test_chaos_engine_reset_clears_counters_with_new_policy() -> None:
    engine = ChaosEngine(ChaosPolicy(scripted_sequence=(FaultMode.RATE_LIMIT_429,)))
    assert engine.evaluate().mode is FaultMode.RATE_LIMIT_429
    engine.reset(ChaosPolicy(seed=1))
    assert engine.total_calls == 0
    assert engine.evaluate().mode is FaultMode.ALLOW


@pytest.mark.unit
def test_chaos_policy_rejects_invalid_probabilities_booleans_ranges() -> None:
    with pytest.raises(ValueError, match="Chaos probability"):
        ChaosPolicy(rate_limit_probability=float("nan"))
    with pytest.raises(ValueError, match="Chaos probability"):
        ChaosPolicy(rate_limit_probability=1.5)
    with pytest.raises(ValueError, match="Sum of chaos probabilities"):
        ChaosPolicy(rate_limit_probability=0.6, unavailable_probability=0.6)
    with pytest.raises(ValueError, match="retry_after_seconds"):
        ChaosPolicy(retry_after_seconds=0)
    with pytest.raises(ValueError, match="retry_after_seconds"):
        ChaosPolicy(retry_after_seconds=True)
    with pytest.raises(ValueError, match="seed"):
        ChaosPolicy(seed=True)


@pytest.mark.unit
def test_meter_fleet_builder_preserves_exact_solar_ratio() -> None:
    assets = build_meter_fleet(
        MeterFleetSpec(
            meter_count=10,
            hes_vendor=HesVendor.ITRON,
            feeder_count=4,
            transformers_per_feeder=2,
            solar_ratio=0.6,
        )
    )
    assert len(assets) == 10
    assert len({a.service_point_code for a in assets if a.service_point_code}) == 10
    assert sum(1 for a in assets if a.is_solar_bidirectional) == 6
    assert all(a.model_code == "ITRON-E650" for a in assets)


@pytest.mark.unit
def test_dst_day_timestamps_emit_92_spring_intervals_100_fall_intervals() -> None:
    us_spring = iter_local_dst_day_timestamps(
        year=2026, month=3, day=8, iana_timezone="America/Chicago"
    )
    us_fall = iter_local_dst_day_timestamps(
        year=2026, month=11, day=1, iana_timezone="America/Chicago"
    )
    assert len(us_spring) == 92
    assert len(us_fall) == 100
    assert len({p.astimezone(UTC) for p in us_fall}) == 100
    with pytest.raises(ValueError, match="interval_minutes"):
        iter_local_dst_day_timestamps(
            year=2026, month=3, day=8, iana_timezone="America/Chicago", interval_minutes=0
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    "iana_tz",
    ["America/Chicago", "Europe/Berlin", "Australia/Lord_Howe", "America/St_Johns"],
)
def test_find_dst_transition_local_times_exact_for_full_half_hour_zones(iana_tz: str) -> None:
    tz = ZoneInfo(iana_tz)
    transitions = find_dst_transition_local_times(iana_tz, year=2026)
    assert transitions.spring_forward_gap_local is not None
    assert transitions.fall_back_ambiguous_local is not None
    assert transitions.spring_forward_gap_minutes > 0
    assert transitions.fall_back_ambiguous_minutes > 0
    for offset in range(transitions.spring_forward_gap_minutes):
        candidate = transitions.spring_forward_gap_local + timedelta(minutes=offset)
        assert _is_nonexistent_local(candidate, tz)
    for offset in range(transitions.fall_back_ambiguous_minutes):
        candidate = transitions.fall_back_ambiguous_local + timedelta(minutes=offset)
        assert _is_ambiguous_local(candidate, tz)


@pytest.mark.unit
def test_resolve_dst_injection_times_rejects_non_dst_zone() -> None:
    with pytest.raises(ValueError, match="no Spring-Forward DST transition"):
        resolve_dst_injection_times(
            IntervalGenerationSpec(
                meter_serials=("M-1",),
                start_utc=datetime(2026, 6, 1, tzinfo=UTC),
                iana_timezone="UTC",
                error_injection=ErrorInjectionProfile(impossible_dst_rows=1),
            )
        )


@pytest.mark.unit
async def test_idempotency_tracker_single_flight_blocks_concurrent_waiters_until_commit() -> None:
    tracker = IdempotencyTracker()
    started = asyncio.Event()
    proceed = asyncio.Event()

    async def _owner() -> str:
        res = await tracker.reserve(idempotency_key="same-key", prefix="req")
        assert not res.is_duplicate
        started.set()
        await proceed.wait()
        await tracker.commit(idempotency_key="same-key", ack_id=res.ack_id)
        return res.ack_id

    async def _waiter() -> tuple[str, bool]:
        await started.wait()
        res = await tracker.reserve(idempotency_key="same-key", prefix="req")
        return res.ack_id, res.is_duplicate

    owner_task = asyncio.create_task(_owner())
    waiter_tasks = [asyncio.create_task(_waiter()) for _ in range(5)]
    await started.wait()
    await asyncio.sleep(0)
    # Waiters MUST remain blocked until owner commits (no phantom 202)
    assert all(not wt.done() for wt in waiter_tasks)
    proceed.set()
    owner_ack = await owner_task
    waiter_results = await asyncio.gather(*waiter_tasks)

    assert owner_ack == "req-000001"
    assert all(ack == "req-000001" and is_dup for ack, is_dup in waiter_results)
    assert tracker.duplicate_attempts == 5
    assert tracker.seen_keys == {"same-key": "req-000001"}


@pytest.mark.unit
async def test_idempotency_tracker_release_on_failure_allows_retry_checks_owner() -> None:
    tracker = IdempotencyTracker()
    first = await tracker.reserve(idempotency_key="k-fail", prefix="req")
    assert not first.is_duplicate
    # Wrong ack_id does NOT release the active reservation
    await tracker.release_on_failure(idempotency_key="k-fail", ack_id="req-999999")
    await tracker.release_on_failure(idempotency_key="", ack_id=first.ack_id)
    # Matching ack_id releases cleanly so a retry claims a new sequence
    await tracker.release_on_failure(idempotency_key="k-fail", ack_id=first.ack_id)
    second = await tracker.reserve(idempotency_key="k-fail", prefix="req")
    assert not second.is_duplicate
    assert second.ack_id == "req-000002"
    await tracker.commit(idempotency_key="k-fail", ack_id=second.ack_id)
    assert tracker.seen_keys == {"k-fail": "req-000002"}


@pytest.mark.unit
def test_evaluate_rest_chaos_response_covers_all_fault_modes() -> None:
    engine = ChaosEngine(
        ChaosPolicy(
            retry_after_seconds=30,
            scripted_sequence=(
                FaultMode.UNAVAILABLE_503,
                FaultMode.MALFORMED_BODY,
                FaultMode.VENDOR_ERROR,
                FaultMode.ALLOW,
            ),
        )
    )
    r503 = evaluate_rest_chaos_response(
        engine, vendor_label="ZONOS", extra_error_fields={"success": False}
    )
    assert r503 is not None
    assert r503.status_code == 503
    assert r503.headers["Retry-After"] == "30"
    assert b'"success":false' in r503.body

    r_mal = evaluate_rest_chaos_response(engine, vendor_label="ZONOS")
    assert r_mal is not None
    assert r_mal.status_code == 200
    assert b"{malformed-zonos-json" in r_mal.body

    r_err = evaluate_rest_chaos_response(
        engine, vendor_label="ZONOS", extra_error_fields={"success": False}
    )
    assert r_err is not None
    assert r_err.status_code == 422
    assert b"ZONOS_VENDOR_ERROR" in r_err.body

    assert evaluate_rest_chaos_response(engine, vendor_label="ZONOS") is None


@pytest.mark.unit
async def test_parse_json_object_enforces_size_limit_utf8_dict_root() -> None:
    app = FastAPI()

    @app.post("/echo")
    async def echo(request: Request) -> Response:
        res = await parse_json_object(request, max_bytes=32)
        if res.is_err:
            return res.unwrap_err()
        return JSONResponse(status_code=200, content=res.unwrap())

    async with AsgiHttpClientAdapter(app) as client:
        oversize = (
            await client.request("POST", "/echo", content=b'{"x":"' + b"a" * 64 + b'"}')
        ).unwrap()
        assert oversize.status_code == 413
        non_dict = (await client.request("POST", "/echo", content=b"[1, 2, 3]")).unwrap()
        assert non_dict.status_code == 400
        bad_utf8 = (await client.request("POST", "/echo", content=b"\xff\xfe")).unwrap()
        assert bad_utf8.status_code == 400
        valid = (await client.request("POST", "/echo", content=b'{"ok":true}')).unwrap()
        assert valid.status_code == 200


@pytest.mark.unit
def test_parse_iso_utc_handles_default_offset_rejections() -> None:
    fallback = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    assert parse_iso_utc(None, field_name="ts", default=fallback).unwrap() == fallback
    assert parse_iso_utc("2026-06-01T05:30:00+05:30", field_name="ts").unwrap() == fallback
    for invalid in (None, "", "   ", 123, "not-a-date", "2026-06-01T00:00:00"):
        res = parse_iso_utc(invalid, field_name="ts")
        assert res.is_err
        assert res.unwrap_err().status_code == 400


@pytest.mark.unit
@pytest.mark.parametrize("raw", [None, True, False, -1, 1.5, "10"])
def test_parse_non_negative_int_rejects_invalid_values(raw: object) -> None:
    res = parse_non_negative_int(raw, field_name="recordCount")
    assert res.is_err
    assert res.unwrap_err().status_code == 400


@pytest.mark.unit
def test_safe_key_validators_block_cwe22_traversal_segments() -> None:
    assert validate_safe_key_segment("slice_001-a.b", field_name="sliceId").is_ok
    for bad in ("", ".", "..", "../secret", "a/b", "a\\b", "bad\x00key"):
        assert validate_safe_key_segment(bad, field_name="sliceId").is_err
    assert validate_bronze_prefix("bronze/landis_gyr/") == "bronze/landis_gyr"
    for bad_prefix in ("", "../escape", "bronze/../etc", "bronze\\win"):
        with pytest.raises(ValueError, match="bronze_prefix"):
            validate_bronze_prefix(bad_prefix)


@pytest.mark.unit
async def test_asgi_http_client_adapter_fails_closed_after_aclose() -> None:
    app = FastAPI()
    adapter = AsgiHttpClientAdapter(app)
    await adapter.aclose()
    res = await adapter.request("GET", "http://simulator.local/ping")
    assert res.is_err
    assert res.unwrap_err().code == "SIMULATOR_HTTP_CLIENT_CLOSED"


@pytest.mark.unit
async def test_asgi_http_client_adapter_rejects_ambiguous_body_infinite_retry_after() -> None:
    app = FastAPI()

    @app.get("/inf-retry")
    async def inf_retry() -> Response:
        return Response(status_code=429, headers={"Retry-After": "inf"})

    async with AsgiHttpClientAdapter(app) as client:
        ambiguous = await client.request("POST", "/inf-retry", json_body={"a": 1}, content=b"raw")
        assert ambiguous.is_err
        assert ambiguous.unwrap_err().code == "SIMULATOR_HTTP_AMBIGUOUS_BODY"
        resp = (await client.request("GET", "/inf-retry")).unwrap()
        assert resp.retry_after_seconds is None


@pytest.mark.unit
def test_payload_spec_rejects_invalid_parameters() -> None:
    with pytest.raises(ValueError, match="corrupt_rows"):
        ErrorInjectionProfile(corrupt_rows=-1)
    with pytest.raises(ValueError, match="meter_count"):
        MeterFleetSpec(meter_count=0)
    with pytest.raises(ValueError, match="feeder_count"):
        MeterFleetSpec(feeder_count=0)
    with pytest.raises(ValueError, match="transformers_per_feeder"):
        MeterFleetSpec(transformers_per_feeder=0)
    with pytest.raises(ValueError, match="solar_ratio"):
        MeterFleetSpec(solar_ratio=float("nan"))
    with pytest.raises(ValueError, match="meter_serials"):
        IntervalGenerationSpec(meter_serials=(), start_utc=datetime(2026, 1, 1, tzinfo=UTC))
    with pytest.raises(ValueError, match="timezone-aware"):
        IntervalGenerationSpec(meter_serials=("M-1",), start_utc=datetime(2026, 1, 1))
    with pytest.raises(ValueError, match="intervals_per_meter"):
        IntervalGenerationSpec(
            meter_serials=("M-1",),
            start_utc=datetime(2026, 1, 1, tzinfo=UTC),
            intervals_per_meter=0,
        )
    with pytest.raises(ValueError, match="interval_minutes"):
        IntervalGenerationSpec(
            meter_serials=("M-1",),
            start_utc=datetime(2026, 1, 1, tzinfo=UTC),
            interval_minutes=7,
        )


@pytest.mark.unit
def test_payload_spec_helpers_compute_quarantine_totals_timestamps_kwh() -> None:
    inj = ErrorInjectionProfile(corrupt_rows=2, unknown_meter_rows=3, impossible_dst_rows=1)
    assert inj.total_injected_quarantine_rows == 6
    ts = list(
        iter_utc_interval_timestamps(
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            count=3,
            interval_minutes=15,
        )
    )
    assert len(ts) == 3
    assert deterministic_kwh(Decimal("1.000"), 1, 2) == Decimal("1.375")
