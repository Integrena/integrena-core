"""IBM Maximo EAM / WMS simulator: paginated MeterAssets & WorkOrders pull and HMAC webhooks."""

from __future__ import annotations

import threading
from datetime import UTC, datetime

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from seedwork import DomainError, JsonDict, Result
from simulators.common.chaos import ChaosEngine
from simulators.common.discovery_routes import (
    OAuthTokenState,
    attach_component_health_route,
    attach_entity_discovery_routes,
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
from simulators.common.ports import WebhookTransportPort
from simulators.common.webhook_dispatcher import SignedWebhookDispatcher
from simulators.common.world import UtilityAssetRegistry

_EAM_ENTITIES: tuple[str, ...] = ("MeterAssets", "WorkOrders")
_WORK_TYPES: tuple[str, ...] = ("METER_INSPECTION", "METER_REPLACEMENT", "TAMPER_INVESTIGATION")


class MaximoEamComponent:
    """Independent Maximo EAM utility app simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        registry: UtilityAssetRegistry,
        webhook_transport: WebhookTransportPort | None = None,
        target_webhook_url: str | None = None,
        webhook_secret: str | None = None,
        require_auth: bool = False,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 301,
    ) -> None:
        self._registry = registry
        self._webhook_transport = webhook_transport
        self._initial_target_webhook_url = target_webhook_url
        self._initial_webhook_secret = webhook_secret
        self._target_webhook_url = target_webhook_url
        self._webhook_secret = webhook_secret
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._seed = seed
        self._webhook_dispatcher = SignedWebhookDispatcher()
        self._lock = threading.Lock()
        self._profile = resolve_default_profile(
            UtilityComponentKind.EAM,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._chaos = ChaosEngine(self._profile.chaos_policy)
        self._oauth = OAuthTokenState(
            require_auth=require_auth,
            expire_every_n=self._profile.auth_expire_every_n,
        )
        self._emitted_total = 0
        self._webhooks_delivered = 0
        self._emit_errors = 0
        self._discovery_served = 0
        self._tick_seq = 0
        self._last_tick_at_utc: datetime | None = None

        self._app = FastAPI(title="Integrena Maximo EAM / WMS Simulator")
        attach_component_health_route(
            self._app,
            component_id=self.component_id,
            chaos=self._chaos,
        )
        attach_entity_discovery_routes(
            self._app,
            vendor_label="MAXIMO_EAM",
            registry=self._registry,
            chaos=self._chaos,
            allowed_entities=_EAM_ENTITIES,
            default_page_size_fn=lambda: self._profile.page_size,
            is_degraded_fn=lambda: self._profile.health_profile is HealthProfile.DEGRADED,
            oauth_state=self._oauth,
            on_request_served=self._record_discovery_served,
        )

        @self._app.get("/sim/stats")
        async def stats() -> JSONResponse:
            with self._lock:
                served = self._discovery_served
                emitted = self._emitted_total
                wh_sent = self._webhooks_delivered
            return JSONResponse(
                status_code=200,
                content={
                    "component": self.component_id,
                    "records_served": served,
                    "emitted_total": emitted,
                    "webhooks_delivered": wh_sent,
                    "chaos": self._chaos.snapshot_counts(),
                },
            )

    def _record_discovery_served(self, count: int) -> None:
        with self._lock:
            self._discovery_served += count

    @property
    def component_id(self) -> str:
        return "eam_maximo"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.EAM

    @property
    def mount_path(self) -> str:
        return "/eam/maximo"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def chaos(self) -> ChaosEngine:
        return self._chaos

    def get_status(self) -> ComponentStatusSnapshot:
        with self._lock:
            profile = self._profile
            emitted = self._emitted_total
            webhooks_delivered = self._webhooks_delivered
            emit_errors = self._emit_errors
            discovery_served = self._discovery_served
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
            emitted_total=emitted,
            received_total=discovery_served,
            duplicate_attempts=0,
            fault_counts=self._chaos.snapshot_counts(),
            emit_errors=emit_errors,
            last_tick_at_utc=last_tick,
            webhooks_delivered=webhooks_delivered,
            discovery_records_served=discovery_served,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.EAM,
                self._profile,
                update,
                seed=self._seed,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            new_profile, chaos_changed = upd_res.unwrap()
            self._profile = new_profile
            if update.target_webhook_url is not None:
                self._target_webhook_url = update.target_webhook_url.strip()
            if update.webhook_secret is not None:
                self._webhook_secret = update.webhook_secret
            if chaos_changed:
                self._chaos.reset(new_profile.chaos_policy)
            self._oauth.set_expire_every_n(new_profile.auth_expire_every_n)
        return Result.ok(self.get_status())

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]:
        ts = now_utc.astimezone(UTC)
        with self._lock:
            profile = self._profile
            webhook_url = self._target_webhook_url
            webhook_secret = self._webhook_secret
            if profile.load_profile is LoadProfile.PAUSED:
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
            self._tick_seq += 1
            tick_seq = self._tick_seq

        serials = self._registry.all_meter_serials()
        records: list[JsonDict] = []
        iso_ts = ts.isoformat()
        for idx in range(min(profile.batch_size, max(1, len(serials)))):
            serial = serials[(tick_seq + idx) % len(serials)] if serials else f"MTR-{idx + 1:05d}"
            topo = self._registry.topology_for_meter(serial)
            sp_code = str(topo["service_point_code"]) if topo is not None else f"SP-{idx + 1:05d}"
            wo_rec: JsonDict = {
                "external_work_order_id": f"EAM-WO-SIM-T{tick_seq:05d}-{idx + 1:04d}",
                "service_point_id": sp_code,
                "work_type": _WORK_TYPES[(tick_seq + idx) % len(_WORK_TYPES)],
                "status": "DISPATCHED",
                "priority": ((tick_seq + idx) % 3) + 1,
                "meter_serial": serial,
                "assigned_crew": f"CREW-NORTH-{(tick_seq + idx) % 5 + 1:02d}",
                "created_at_utc": iso_ts,
                "updated_at_utc": iso_ts,
            }
            self._registry.record_mutation("WorkOrders", wo_rec, recorded_at_utc=ts)
            records.append(wo_rec)

        errors: list[str] = []
        webhook_deliveries = 0
        dispatch_res = await self._webhook_dispatcher.dispatch(
            component_id=self.component_id,
            transport=self._webhook_transport,
            target_url=webhook_url,
            secret=webhook_secret,
            records=records,
            now_utc=ts,
        )
        if dispatch_res.is_err:
            err = dispatch_res.unwrap_err()
            errors.append(f"webhook:{err.code}:{err.message}")
        elif dispatch_res.unwrap() is not None:
            webhook_deliveries = 1

        with self._lock:
            self._emitted_total += len(records)
            self._webhooks_delivered += webhook_deliveries
            self._emit_errors += len(errors)
            self._last_tick_at_utc = ts

        return Result.ok(
            ComponentTickResult(
                component_id=self.component_id,
                kind=self.kind,
                load_profile=profile.load_profile,
                health_profile=profile.health_profile,
                emitted_count=len(records),
                webhook_deliveries=webhook_deliveries,
                errors=tuple(errors),
                ticked_at_utc=ts,
            )
        )

    def reset(self) -> None:
        with self._lock:
            self._profile = resolve_default_profile(
                UtilityComponentKind.EAM,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._target_webhook_url = self._initial_target_webhook_url
            self._webhook_secret = self._initial_webhook_secret
            self._chaos.reset(self._profile.chaos_policy)
            self._oauth.reset(expire_every_n=self._profile.auth_expire_every_n)
            self._emitted_total = 0
            self._webhooks_delivered = 0
            self._emit_errors = 0
            self._discovery_served = 0
            self._tick_seq = 0
            self._last_tick_at_utc = None
