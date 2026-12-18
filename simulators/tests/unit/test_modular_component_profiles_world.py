"""Pure zero-mock unit tests for orthogonal profiles, UtilityAssetRegistry, OAuth state, and ring buffers."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy.entities.models import HesVendor
from simulators.common import (
    BoundedRingBuffer,
    ComponentModeUpdate,
    ComponentPreset,
    FleetScale,
    HealthProfile,
    IdempotencyTracker,
    LoadProfile,
    OAuthTokenState,
    UtilityAssetRegistry,
    UtilityComponentKind,
    decode_cursor,
    encode_cursor,
    expand_preset,
    resolve_default_profile,
    resolve_updated_profile,
)
from simulators.control import compute_tick_interval_seconds


@pytest.mark.unit
def test_expand_preset_maps_orthogonal_load_health_pairs() -> None:
    assert expand_preset(ComponentPreset.PAUSED) == (LoadProfile.PAUSED, HealthProfile.HEALTHY)
    assert expand_preset(ComponentPreset.NORMAL) == (LoadProfile.NORMAL, HealthProfile.HEALTHY)
    assert expand_preset(ComponentPreset.PEAK) == (LoadProfile.PEAK, HealthProfile.HEALTHY)
    assert expand_preset(ComponentPreset.CRITICAL) == (LoadProfile.CRITICAL, HealthProfile.HEALTHY)
    assert expand_preset(ComponentPreset.DEGRADED) == (LoadProfile.NORMAL, HealthProfile.DEGRADED)
    assert expand_preset(ComponentPreset.CRITICAL_DEGRADED) == (
        LoadProfile.CRITICAL,
        HealthProfile.DEGRADED,
    )
    assert expand_preset(ComponentPreset.FAULTED) == (LoadProfile.NORMAL, HealthProfile.FAULTED)


@pytest.mark.unit
def test_resolve_default_profile_scales_volume_independently_of_health() -> None:
    normal_healthy = resolve_default_profile(
        UtilityComponentKind.HES,
        LoadProfile.NORMAL,
        HealthProfile.HEALTHY,
    )
    critical_degraded = resolve_default_profile(
        UtilityComponentKind.HES,
        LoadProfile.CRITICAL,
        HealthProfile.DEGRADED,
    )
    paused_faulted = resolve_default_profile(
        UtilityComponentKind.CIS,
        LoadProfile.PAUSED,
        HealthProfile.FAULTED,
    )

    assert critical_degraded.events_per_minute > normal_healthy.events_per_minute
    assert critical_degraded.batch_size > normal_healthy.batch_size
    assert normal_healthy.chaos_policy.unavailable_probability == 0.0
    assert critical_degraded.chaos_policy.unavailable_probability > 0.0
    assert critical_degraded.error_injection.corrupt_rows > 0
    assert paused_faulted.events_per_minute == 0
    assert paused_faulted.chaos_policy.unavailable_probability == 1.0
    assert paused_faulted.auth_expire_every_n == 0


@pytest.mark.unit
def test_component_mode_update_rejects_out_of_range_overrides() -> None:
    bad_epm = ComponentModeUpdate(events_per_minute=-1).resolve_modes(
        current_load=LoadProfile.NORMAL,
        current_health=HealthProfile.HEALTHY,
    )
    assert bad_epm.is_err
    assert bad_epm.unwrap_err().code == "INVALID_SIMULATOR_PROFILE"

    bad_batch = ComponentModeUpdate(batch_size=0).resolve_modes(
        current_load=LoadProfile.NORMAL,
        current_health=HealthProfile.HEALTHY,
    )
    assert bad_batch.is_err

    bad_page = ComponentModeUpdate(page_size=50_000).resolve_modes(
        current_load=LoadProfile.NORMAL,
        current_health=HealthProfile.HEALTHY,
    )
    assert bad_page.is_err

    bad_url = ComponentModeUpdate(target_webhook_url="   ").resolve_modes(
        current_load=LoadProfile.NORMAL,
        current_health=HealthProfile.HEALTHY,
    )
    assert bad_url.is_err
    assert bad_url.unwrap_err().code == "INVALID_WEBHOOK_URL"

    bad_scheme = ComponentModeUpdate(target_webhook_url="ftp://invalid.local/hook").resolve_modes(
        current_load=LoadProfile.NORMAL,
        current_health=HealthProfile.HEALTHY,
    )
    assert bad_scheme.is_err
    assert bad_scheme.unwrap_err().code == "INVALID_WEBHOOK_URL"


@pytest.mark.unit
def test_utility_asset_registry_maintains_referential_integrity_across_all_entities() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42)

    consumers = registry.slice_entity("Consumers", page_size=100).unwrap().records
    premises = registry.slice_entity("Premises", page_size=100).unwrap().records
    service_points = registry.slice_entity("ServicePoints", page_size=100).unwrap().records
    topology = registry.slice_entity("GridTopology", page_size=100).unwrap().records
    meters = registry.slice_entity("MeterAssets", page_size=100).unwrap().records
    bindings = registry.slice_entity("MeterHesBindings", page_size=100).unwrap().records

    assert len(meters) == 20
    assert len(bindings) == 20
    account_numbers = {str(c["account_number"]) for c in consumers}
    premise_codes = {str(p["premise_code"]) for p in premises}
    sp_codes = {str(sp["service_point_code"]) for sp in service_points}

    for sp in service_points:
        assert str(sp["account_number"]) in account_numbers
        assert str(sp["premise_code"]) in premise_codes
    for topo in topology:
        assert str(topo["service_point_code"]) in sp_codes
    for meter in meters:
        assert str(meter["service_point_code"]) in sp_codes
        assert registry.topology_for_meter(str(meter["meter_serial"])) is not None

    # All 4 HES vendors receive balanced slices
    for vendor in (HesVendor.LANDIS_GYR, HesVendor.ITRON, HesVendor.SIEMENS, HesVendor.ZONOS):
        assert len(registry.meter_serials_for_vendor(vendor)) == 5


@pytest.mark.unit
def test_utility_asset_registry_cursor_pagination_walks_full_dataset() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI, seed=7)
    seen_serials: list[str] = []
    cursor: str | None = None
    pages = 0

    while True:
        page = registry.slice_entity("MeterAssets", cursor=cursor, page_size=6).unwrap()
        pages += 1
        seen_serials.extend(str(rec["meter_serial"]) for rec in page.records)
        if not page.has_more:
            break
        cursor = page.next_cursor

    assert pages == 4
    assert len(seen_serials) == 20
    assert len(set(seen_serials)) == 20


@pytest.mark.unit
def test_cursor_decoder_rejects_malformed_cursors() -> None:
    assert decode_cursor(encode_cursor(12)).unwrap() == 12
    assert decode_cursor("not-valid-base64!!!").is_err
    assert decode_cursor("e30=").is_err  # {} missing "o"


@pytest.mark.unit
def test_utility_asset_registry_reset_clears_recorded_mutations() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI, seed=9)
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    before_count = len(registry.slice_entity("ServiceOrders", page_size=100).unwrap().records)
    mut_res = registry.record_mutation(
        "ServiceOrders",
        {
            "external_order_id": "CIS-SO-MUT-1",
            "service_point_id": "SP-00001",
            "order_type": "REMOTE_CONNECT",
            "status": "VALIDATED",
        },
        recorded_at_utc=now,
    )
    assert mut_res.is_ok
    assert registry.mutation_count == 1
    assert len(registry.slice_entity("ServiceOrders", page_size=100).unwrap().records) == (
        before_count + 1
    )

    registry.reset()
    assert registry.mutation_count == 0
    assert (
        len(registry.slice_entity("ServiceOrders", page_size=100).unwrap().records) == before_count
    )
    alignment = registry.seed_alignment_records(count=2)
    assert len(alignment["MeterAssets"]) == 2


@pytest.mark.unit
def test_bounded_ring_buffer_caps_memory_while_tracking_exact_total() -> None:
    buf: BoundedRingBuffer[int] = BoundedRingBuffer(maxlen=3)
    for idx in range(10):
        buf.append(idx)

    assert len(buf) == 3
    assert buf.total_count == 10
    assert list(buf) == [7, 8, 9]
    buf.clear()
    assert buf.total_count == 0
    assert len(buf) == 0


@pytest.mark.unit
def test_oauth_token_state_rotates_bearer_tokens_on_issue() -> None:
    oauth = OAuthTokenState(require_auth=True, expire_every_n=2)
    tok1 = oauth.issue_token()
    tok2 = oauth.issue_token()
    assert tok1["access_token"] != tok2["access_token"]
    assert oauth.issued_count == 2
    oauth.reset(expire_every_n=0)
    assert oauth.issued_count == 0


@pytest.mark.unit
def test_resolve_updated_profile_preserves_custom_overrides_across_orthogonal_edits() -> None:
    base = resolve_default_profile(
        UtilityComponentKind.CIS,
        LoadProfile.NORMAL,
        HealthProfile.HEALTHY,
        seed=42,
    )
    custom, chaos_changed_1 = resolve_updated_profile(
        UtilityComponentKind.CIS,
        base,
        ComponentModeUpdate(batch_size=17, page_size=42, events_per_minute=33),
        seed=42,
    ).unwrap()
    assert chaos_changed_1 is False
    assert custom.batch_size == 17
    assert custom.page_size == 42

    # Updating only health_profile must NOT clobber custom batch_size/page_size/events_per_minute
    degraded, chaos_changed_2 = resolve_updated_profile(
        UtilityComponentKind.CIS,
        custom,
        ComponentModeUpdate(health_profile=HealthProfile.DEGRADED),
        seed=42,
    ).unwrap()
    assert chaos_changed_2 is True
    assert degraded.health_profile is HealthProfile.DEGRADED
    assert degraded.batch_size == 17
    assert degraded.page_size == 42
    assert degraded.events_per_minute == 33


@pytest.mark.unit
def test_grid_topology_mutation_upserts_in_place_updates_meter_lookup() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42)
    serial = registry.all_meter_serials()[0]
    before_topo = registry.topology_for_meter(serial)
    assert before_topo is not None
    sp_code = str(before_topo["service_point_code"])
    before_count = len(registry.slice_entity("GridTopology", page_size=100).unwrap().records)

    registry.record_mutation(
        "GridTopology",
        {
            "service_point_code": sp_code,
            "substation_id": "SUB-NEW-99",
            "feeder_id": "FDR-NEW-99",
            "transformer_id": "TX-NEW-99",
            "phase_configuration": "ABC",
        },
    ).unwrap()

    after_count = len(registry.slice_entity("GridTopology", page_size=100).unwrap().records)
    assert after_count == before_count
    after_topo = registry.topology_for_meter(serial)
    assert after_topo is not None
    assert after_topo["feeder_id"] == "FDR-NEW-99"


@pytest.mark.unit
async def test_idempotency_tracker_enforces_lru_bound() -> None:
    tracker = IdempotencyTracker(max_entries=3)
    for idx in range(5):
        res = await tracker.reserve(idempotency_key=f"k-{idx}", prefix="ack")
        await tracker.commit(idempotency_key=f"k-{idx}", ack_id=res.ack_id)

    seen = tracker.seen_keys
    assert len(seen) == 3
    assert "k-0" not in seen
    assert "k-4" in seen


@pytest.mark.unit
def test_compute_tick_interval_scales_with_events_per_minute() -> None:
    assert compute_tick_interval_seconds(12) == 5.0
    assert compute_tick_interval_seconds(120) == 0.5
    assert compute_tick_interval_seconds(600) == 0.1
    assert compute_tick_interval_seconds(0, idle_poll_seconds=1.5) == 1.5
