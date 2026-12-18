"""OMS Core simulator: real-time outage batch & feeder-escalation receiver with latency telemetry."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import TargetSystem
from seedwork import DomainError, Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy
from simulators.common.discovery_routes import (
    BoundedRingBuffer,
    attach_component_health_route,
)
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
)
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


@dataclass(frozen=True)
class OmsOutageBatchRecord:
    """Recorded OMS real-time outage alert batch with end-to-end detection latency telemetry."""

    ack_id: str
    idempotency_key: str
    cluster_ref_id: str | None
    outage_count: int
    received_at_utc: datetime
    detection_latencies_ms: tuple[float, ...]
    max_detection_latency_ms: float


@dataclass
class OmsCoreSimulatorState:
    """Inspectable per-instance state for OMS Core simulator with O(1) bounded memory."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    oms_batches: BoundedRingBuffer[OmsOutageBatchRecord] = field(default_factory=BoundedRingBuffer)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _total_outages_received: int = field(default=0, init=False)
    _max_detection_latency_ms: float = field(default=0.0, init=False)

    def record_batch(self, batch: OmsOutageBatchRecord) -> None:
        self.oms_batches.append(batch)
        with self._lock:
            self._total_outages_received += batch.outage_count
            if batch.max_detection_latency_ms > self._max_detection_latency_ms:
                self._max_detection_latency_ms = batch.max_detection_latency_ms

    @property
    def total_oms_outages_received(self) -> int:
        with self._lock:
            return self._total_outages_received

    @property
    def max_detection_latency_ms(self) -> float:
        with self._lock:
            return self._max_detection_latency_ms

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts

    def reset_counters(self) -> None:
        self.oms_batches.clear()
        with self._lock:
            self._total_outages_received = 0
            self._max_detection_latency_ms = 0.0


def create_oms_core_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
) -> tuple[FastAPI, OmsCoreSimulatorState]:
    """Build a standalone FastAPI ASGI simulator for OMS outage alert reception."""
    state = OmsCoreSimulatorState(chaos=ChaosEngine(chaos_policy))
    app = FastAPI(title="Integrena OMS Core Simulator")
    attach_component_health_route(app, component_id="oms_core", chaos=state.chaos)

    @app.post("/oms/v1/outages")
    async def receive_oms_outages(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label=TargetSystem.OMS.value.upper(),
        )
        if fault is not None:
            return fault

        now_utc = datetime.now(UTC)
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        raw_outages = body.get("outages")
        if not isinstance(raw_outages, list):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_OUTAGES",
                    "message": "Field 'outages' must be a JSON array.",
                },
            )
        latencies: list[float] = []
        for idx, item in enumerate(raw_outages):
            if not isinstance(item, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_OUTAGE_ITEM",
                        "message": f"outages[{idx}] must be a JSON object.",
                    },
                )
            if "detectedAtUtc" in item:
                ts_res = parse_iso_utc(
                    item.get("detectedAtUtc"), field_name=f"outages[{idx}].detectedAtUtc"
                )
                if ts_res.is_err:
                    return ts_res.unwrap_err()
                delta_ms = max(0.0, (now_utc - ts_res.unwrap()).total_seconds() * 1000.0)
                latencies.append(delta_ms)

        cluster_raw = body.get("clusterRefId")
        if cluster_raw is not None and not isinstance(cluster_raw, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLUSTER_REF_ID",
                    "message": "Field 'clusterRefId' must be a string or null.",
                },
            )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="oms-ack",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={"ackId": reservation.ack_id, "duplicate": True},
            )

        try:
            state.record_batch(
                OmsOutageBatchRecord(
                    ack_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    cluster_ref_id=cluster_raw,
                    outage_count=len(raw_outages),
                    received_at_utc=now_utc,
                    detection_latencies_ms=tuple(latencies),
                    max_detection_latency_ms=max(latencies) if latencies else 0.0,
                )
            )
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        return JSONResponse(
            status_code=202,
            content={"ackId": reservation.ack_id, "accepted": len(raw_outages)},
        )

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "component": "oms_core",
                "batches": state.oms_batches.total_count,
                "outages_received": state.total_oms_outages_received,
                "max_detection_latency_ms": round(state.max_detection_latency_ms, 3),
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state


class CoreOmsComponent:
    """Independent OMS Core utility app simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 501,
    ) -> None:
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._seed = seed
        self._lock = threading.Lock()
        self._profile = resolve_default_profile(
            UtilityComponentKind.OMS,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._last_tick_at_utc: datetime | None = None
        app, state = create_oms_core_simulator_app(chaos_policy=self._profile.chaos_policy)
        self._app = app
        self._state = state

    @property
    def component_id(self) -> str:
        return "oms_core"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.OMS

    @property
    def mount_path(self) -> str:
        return "/oms/core"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def state(self) -> OmsCoreSimulatorState:
        return self._state

    def get_status(self) -> ComponentStatusSnapshot:
        with self._lock:
            profile = self._profile
            last_tick = self._last_tick_at_utc
        return ComponentStatusSnapshot(
            component_id=self.component_id,
            kind=self.kind,
            mount_path=self.mount_path,
            load_profile=profile.load_profile,
            health_profile=profile.health_profile,
            events_per_minute=profile.events_per_minute,
            batch_size=profile.batch_size,
            page_size=profile.page_size,
            emitted_total=0,
            received_total=self._state.total_oms_outages_received,
            duplicate_attempts=self._state.duplicate_delivery_attempts,
            fault_counts=self._state.chaos.snapshot_counts(),
            emit_errors=0,
            max_detection_latency_ms=self._state.max_detection_latency_ms,
            last_tick_at_utc=last_tick,
            oms_outages_received=self._state.total_oms_outages_received,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.OMS,
                self._profile,
                update,
                seed=self._seed,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            new_profile, chaos_changed = upd_res.unwrap()
            self._profile = new_profile
            if chaos_changed:
                self._state.chaos.reset(new_profile.chaos_policy)
        return Result.ok(self.get_status())

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]:
        ts = now_utc.astimezone(UTC)
        with self._lock:
            profile = self._profile
            self._last_tick_at_utc = ts
        return Result.ok(
            ComponentTickResult(
                component_id=self.component_id,
                kind=self.kind,
                load_profile=profile.load_profile,
                health_profile=profile.health_profile,
                emitted_count=0,
                ticked_at_utc=ts,
            )
        )

    def reset(self) -> None:
        with self._lock:
            self._profile = resolve_default_profile(
                UtilityComponentKind.OMS,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._state.chaos.reset(self._profile.chaos_policy)
            self._state.idempotency.reset()
            self._state.reset_counters()
            self._last_tick_at_utc = None
