"""Unit tests for simulator concurrency, bounded-memory, supervisor, transport, and parity invariants."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest
from fastapi import FastAPI

from seedwork import DomainError, Result
from simulators.common.http_helpers import IdempotencyTracker
from simulators.common.operating_mode import (
    ComponentModeUpdate,
    ComponentStatusSnapshot,
    ComponentTickResult,
    HealthProfile,
    LoadProfile,
    UtilityComponentKind,
    resolve_default_profile,
    resolve_updated_profile,
)
from simulators.common.world import (
    DEFAULT_LOCAL_SIMULATOR_SCALE,
    DEFAULT_LOCAL_SIMULATOR_SEED,
    FleetScale,
    UtilityAssetRegistry,
)
from simulators.control.registry import ComponentSimulatorRegistry
from simulators.control.supervisor import SimulatorEmitterSupervisor
from simulators.control.transports import HttpxWebhookTransportAdapter


class _DummyEmitterComponent:
    """Minimal UtilitySimulatorComponentPort stub for supervisor loop isolation tests."""

    def __init__(
        self,
        component_id: str,
        *,
        events_per_minute: int,
        should_crash: bool = False,
    ) -> None:
        self._component_id = component_id
        self._events_per_minute = events_per_minute
        self._should_crash = should_crash
        self._app = FastAPI()
        self.tick_count = 0

    @property
    def component_id(self) -> str:
        return self._component_id

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.HES

    @property
    def mount_path(self) -> str:
        return f"/test/{self._component_id}"

    @property
    def app(self) -> FastAPI:
        return self._app

    def set_events_per_minute(self, value: int) -> None:
        self._events_per_minute = value

    def get_status(self) -> ComponentStatusSnapshot:
        return ComponentStatusSnapshot(
            component_id=self._component_id,
            kind=self.kind,
            mount_path=self.mount_path,
            load_profile=LoadProfile.NORMAL,
            health_profile=HealthProfile.HEALTHY,
            events_per_minute=self._events_per_minute,
            batch_size=1,
            page_size=10,
            emitted_total=self.tick_count,
            received_total=0,
            duplicate_attempts=0,
            fault_counts={},
            emit_errors=0,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        if update.events_per_minute is not None:
            self._events_per_minute = update.events_per_minute
        return Result.ok(self.get_status())

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]:
        self.tick_count += 1
        if self._should_crash:
            raise RuntimeError("simulated component crash")
        return Result.ok(
            ComponentTickResult(
                component_id=self._component_id,
                kind=self.kind,
                load_profile=LoadProfile.NORMAL,
                health_profile=HealthProfile.HEALTHY,
                emitted_count=1,
                ticked_at_utc=now_utc,
            )
        )

    def reset(self) -> None:
        self.tick_count = 0


@pytest.mark.unit
async def test_idempotency_tracker_fences_stale_pre_reset_commit() -> None:
    tracker = IdempotencyTracker()
    first = await tracker.reserve(idempotency_key="key-aba", prefix="ack")
    assert first.is_duplicate is False

    tracker.reset()

    second = await tracker.reserve(idempotency_key="key-aba", prefix="ack")
    assert second.is_duplicate is False
    assert second.generation > first.generation

    # Stale pre-reset commit must NOT corrupt or settle the post-reset reservation
    await tracker.commit(
        idempotency_key="key-aba",
        ack_id=first.ack_id,
        generation=first.generation,
    )
    assert tracker.committed_count == 0

    await tracker.commit(
        idempotency_key="key-aba",
        ack_id=second.ack_id,
        generation=second.generation,
    )
    assert tracker.committed_count == 1

    dup = await tracker.reserve(idempotency_key="key-aba", prefix="ack")
    assert dup.is_duplicate is True
    assert dup.ack_id == second.ack_id


@pytest.mark.unit
async def test_idempotency_tracker_fences_stale_pre_reset_release() -> None:
    tracker = IdempotencyTracker()
    first = await tracker.reserve(idempotency_key="key-rel", prefix="ack")
    tracker.reset()
    second = await tracker.reserve(idempotency_key="key-rel", prefix="ack")

    # Stale pre-reset release must NOT evict the post-reset in-flight reservation
    await tracker.release_on_failure(
        idempotency_key="key-rel",
        ack_id=first.ack_id,
        generation=first.generation,
    )
    await tracker.commit(
        idempotency_key="key-rel",
        ack_id=second.ack_id,
        generation=second.generation,
    )
    assert tracker.committed_count == 1


@pytest.mark.unit
def test_world_dynamic_orders_evict_fifo_at_capacity() -> None:
    world = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42, max_dynamic_orders=3)
    base_slice = world.slice_entity("ServiceOrders", page_size=100).unwrap()
    base_count = len(base_slice.records)
    ts = datetime(2026, 12, 14, 0, 0, tzinfo=UTC)

    for idx in range(5):
        world.record_mutation(
            "ServiceOrders",
            {"external_order_id": f"SO-DYN-{idx}", "status": "VALIDATED"},
            recorded_at_utc=ts,
        )

    page = world.slice_entity("ServiceOrders", page_size=100).unwrap()
    assert len(page.records) == base_count + 3
    dyn_ids = [
        str(rec["external_order_id"])
        for rec in page.records
        if str(rec["external_order_id"]).startswith("SO-DYN-")
    ]
    assert dyn_ids == ["SO-DYN-2", "SO-DYN-3", "SO-DYN-4"]


@pytest.mark.unit
def test_world_meter_asset_reassignment_updates_topology_lookup() -> None:
    world = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42)
    serial = world.all_meter_serials()[0]
    original_topo = world.topology_for_meter(serial)
    assert original_topo is not None
    sp_page = world.slice_entity("ServicePoints", page_size=10).unwrap()
    target_sp = next(
        str(sp["service_point_code"])
        for sp in sp_page.records
        if str(sp["service_point_code"]) != str(original_topo["service_point_code"])
    )

    world.record_mutation(
        "MeterAssets",
        {"meter_serial": serial, "service_point_code": target_sp},
        recorded_at_utc=datetime(2026, 12, 14, 1, 0, tzinfo=UTC),
    )
    updated_topo = world.topology_for_meter(serial)
    assert updated_topo is not None
    assert str(updated_topo["service_point_code"]) == target_sp


@pytest.mark.unit
def test_operating_mode_rejects_blank_webhook_secret() -> None:
    base = resolve_default_profile(
        UtilityComponentKind.CIS,
        LoadProfile.NORMAL,
        HealthProfile.HEALTHY,
        seed=1,
    )
    res = resolve_updated_profile(
        UtilityComponentKind.CIS,
        base,
        ComponentModeUpdate(webhook_secret="   "),
        seed=1,
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WEBHOOK_SECRET"


@pytest.mark.unit
async def test_httpx_webhook_transport_rejects_send_after_aclose() -> None:
    transport = HttpxWebhookTransportAdapter()
    await transport.aclose()
    res = await transport.send_webhook(
        url="http://127.0.0.1:9999/webhook",
        body_bytes=b"{}",
        headers={},
        record_count=1,
    )
    assert res.is_err
    assert res.unwrap_err().code == "SIM_WEBHOOK_TRANSPORT_CLOSED"


@pytest.mark.unit
async def test_supervisor_live_loop_isolates_crashing_component_from_healthy_sibling() -> None:
    world = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42)
    reg = ComponentSimulatorRegistry(asset_registry=world)
    crashing = _DummyEmitterComponent("crashing_comp", events_per_minute=3000, should_crash=True)
    healthy = _DummyEmitterComponent("healthy_comp", events_per_minute=3000, should_crash=False)
    reg.register(crashing, crashing.app)
    reg.register(healthy, healthy.app)

    supervisor = SimulatorEmitterSupervisor(
        reg,
        min_tick_interval_seconds=0.02,
        max_sleep_quantum_seconds=0.02,
    )
    await supervisor.start()
    try:
        for _ in range(50):
            if crashing.tick_count >= 2 and healthy.tick_count >= 2:
                break
            await asyncio.sleep(0.02)
    finally:
        await supervisor.stop()

    assert crashing.tick_count >= 2
    assert healthy.tick_count >= 2


@pytest.mark.unit
async def test_supervisor_wakeup_quantum_reacts_to_live_cadence_increase() -> None:
    world = UtilityAssetRegistry(scale=FleetScale.MINI, seed=42)
    reg = ComponentSimulatorRegistry(asset_registry=world)
    comp = _DummyEmitterComponent("slow_then_fast", events_per_minute=1)
    reg.register(comp, comp.app)

    supervisor = SimulatorEmitterSupervisor(
        reg,
        min_tick_interval_seconds=0.02,
        max_sleep_quantum_seconds=0.03,
    )
    await supervisor.start()
    try:
        for _ in range(50):
            if comp.tick_count >= 1:
                break
            await asyncio.sleep(0.01)
        initial_ticks = comp.tick_count
        assert initial_ticks == 1

        # Raise cadence from 1/min (60s) to 3000/min (0.02s) while sleeping
        comp.set_events_per_minute(3000)
        for _ in range(50):
            if comp.tick_count >= initial_ticks + 2:
                break
            await asyncio.sleep(0.02)
    finally:
        await supervisor.stop()

    assert comp.tick_count >= initial_ticks + 2


@pytest.mark.unit
def test_default_local_simulator_constants_match_standard_scale() -> None:
    assert DEFAULT_LOCAL_SIMULATOR_SCALE is FleetScale.STANDARD
    assert DEFAULT_LOCAL_SIMULATOR_SEED == 42
    world = UtilityAssetRegistry(
        scale=DEFAULT_LOCAL_SIMULATOR_SCALE,
        seed=DEFAULT_LOCAL_SIMULATOR_SEED,
    )
    assert len(world.all_meter_serials()) == 200
