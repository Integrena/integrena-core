"""Unified HesComponentSimulator wrapping each isolated HES vendor app with profile & emitter lifecycle."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from fastapi import FastAPI

from energy.entities.models import (
    HesVendor,
    MeterEventSeverity,
)
from energy.workflows.contracts import UtilityTopic
from seedwork import DomainError, JsonDict, Result
from simulators.common.chaos import ChaosEngine
from simulators.common.discovery_routes import attach_entity_discovery_routes
from simulators.common.http_helpers import IdempotencyTracker, validate_bronze_prefix
from simulators.common.operating_mode import (
    ComponentModeUpdate,
    ComponentProfile,
    ComponentStatusSnapshot,
    ComponentTickResult,
    HealthProfile,
    LoadProfile,
    UtilityComponentKind,
    resolve_default_profile,
    resolve_updated_profile,
)
from simulators.common.payload_spec import ErrorInjectionProfile, IntervalGenerationSpec
from simulators.common.ports import OutageBusPublisherPort
from simulators.common.world import UtilityAssetRegistry
from simulators.hes.command_routes import (
    HesDeviceCommandState,
    attach_hes_device_command_routes,
    default_command_behavior_for_vendor,
)
from simulators.hes.itron import (
    ItronSimulatorState,
    create_itron_simulator_app,
    generate_multispeak_xml_bytes,
)
from simulators.hes.landis_gyr import (
    LandisSimulatorState,
    create_landis_simulator_app,
    generate_cmep_csv_bytes,
)
from simulators.hes.siemens import (
    SiemensSimulatorState,
    create_siemens_simulator_app,
    generate_energyip_ndjson_bytes,
)
from simulators.hes.zonos import (
    ZonosBillingProfileSpec,
    ZonosSimulatorState,
    create_zonos_simulator_app,
    generate_zonos_profile_bytes,
)
from storage.ports import ObjectStoragePort

IEC_61968_9_POWER_DOWN_EVENT_CODE = "3.26.0.85"

logger = structlog.get_logger(__name__)

_BronzePayloadBuilder = Callable[
    [tuple[str, ...], datetime, ErrorInjectionProfile],
    tuple[bytes, str, str],
]


def _build_landis_bronze(
    meters: tuple[str, ...],
    start_utc: datetime,
    error_injection: ErrorInjectionProfile,
) -> tuple[bytes, str, str]:
    spec = IntervalGenerationSpec(
        meter_serials=meters,
        start_utc=start_utc,
        intervals_per_meter=4,
        error_injection=error_injection,
    )
    return generate_cmep_csv_bytes(spec), "text/csv", "csv"


def _build_itron_bronze(
    meters: tuple[str, ...],
    start_utc: datetime,
    error_injection: ErrorInjectionProfile,
) -> tuple[bytes, str, str]:
    spec = IntervalGenerationSpec(
        meter_serials=meters,
        start_utc=start_utc,
        intervals_per_meter=4,
        error_injection=error_injection,
    )
    return generate_multispeak_xml_bytes(spec), "application/xml", "xml"


def _build_siemens_bronze(
    meters: tuple[str, ...],
    start_utc: datetime,
    error_injection: ErrorInjectionProfile,
) -> tuple[bytes, str, str]:
    spec = IntervalGenerationSpec(
        meter_serials=meters,
        start_utc=start_utc,
        intervals_per_meter=4,
        error_injection=error_injection,
    )
    return generate_energyip_ndjson_bytes(spec), "application/x-ndjson", "ndjson"


def _build_zonos_bronze(
    meters: tuple[str, ...],
    start_utc: datetime,
    error_injection: ErrorInjectionProfile,
) -> tuple[bytes, str, str]:
    spec = ZonosBillingProfileSpec(
        meter_serials=meters,
        captured_at_utc=start_utc,
        max_demand_measured_at_utc=start_utc - timedelta(hours=1),
        tou_tier_count=4,
        corrupt_records=error_injection.corrupt_rows,
    )
    return generate_zonos_profile_bytes(spec), "application/json", "json"


@dataclass(frozen=True)
class _HesVendorDescriptor:
    component_id: str
    mount_path: str
    bronze_prefix: str
    builder: _BronzePayloadBuilder


_HES_DESCRIPTORS: dict[HesVendor, _HesVendorDescriptor] = {
    HesVendor.LANDIS_GYR: _HesVendorDescriptor(
        component_id="hes_landis_gyr",
        mount_path="/hes/landis-gyr",
        bronze_prefix="bronze/landis_gyr",
        builder=_build_landis_bronze,
    ),
    HesVendor.ITRON: _HesVendorDescriptor(
        component_id="hes_itron",
        mount_path="/hes/itron",
        bronze_prefix="bronze/itron",
        builder=_build_itron_bronze,
    ),
    HesVendor.SIEMENS: _HesVendorDescriptor(
        component_id="hes_siemens",
        mount_path="/hes/siemens",
        bronze_prefix="bronze/siemens",
        builder=_build_siemens_bronze,
    ),
    HesVendor.ZONOS: _HesVendorDescriptor(
        component_id="hes_zonos",
        mount_path="/hes/zonos",
        bronze_prefix="bronze/zonos",
        builder=_build_zonos_bronze,
    ),
}

HesVendorState = (
    LandisSimulatorState | ItronSimulatorState | SiemensSimulatorState | ZonosSimulatorState
)


class HesComponentSimulator:
    """Independent HES utility app simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        hes_vendor: HesVendor,
        registry: UtilityAssetRegistry,
        bronze_storage: ObjectStoragePort | None = None,
        outage_publisher: OutageBusPublisherPort | None = None,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 42,
    ) -> None:
        desc = _HES_DESCRIPTORS[hes_vendor]
        self._hes_vendor = hes_vendor
        self._component_id = desc.component_id
        self._mount_path = desc.mount_path
        self._bronze_prefix = validate_bronze_prefix(desc.bronze_prefix)
        self._builder = desc.builder
        self._registry = registry
        self._bronze_storage = bronze_storage
        self._outage_publisher = outage_publisher
        self._seed = seed
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._lock = threading.Lock()
        self._profile: ComponentProfile = resolve_default_profile(
            UtilityComponentKind.HES,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._emitted_total = 0
        self._outages_emitted = 0
        self._bronze_drops_total = 0
        self._emit_errors = 0
        self._tick_seq = 0
        self._discovery_served = 0
        self._last_tick_at_utc: datetime | None = None

        app, state = self._build_vendor_app()
        self._app = app
        self._vendor_state = state

        attach_entity_discovery_routes(
            self._app,
            vendor_label=f"HES_{hes_vendor.value.upper()}",
            registry=self._registry,
            chaos=self._chaos(),
            allowed_entities=("MeterHesBindings",),
            default_page_size_fn=lambda: self._profile.page_size,
            is_degraded_fn=lambda: self._profile.health_profile is HealthProfile.DEGRADED,
            hes_vendor=self._hes_vendor,
            on_request_served=self._record_discovery_served,
        )
        self._command_state: HesDeviceCommandState = attach_hes_device_command_routes(
            self._app,
            hes_vendor=self._hes_vendor,
            chaos=self._chaos(),
            idempotency=self._idempotency(),
        )

    def _build_vendor_app(self) -> tuple[FastAPI, HesVendorState]:
        if self._hes_vendor is HesVendor.LANDIS_GYR:
            return create_landis_simulator_app(
                chaos_policy=self._profile.chaos_policy,
                bronze_storage=self._bronze_storage,
                bronze_prefix=self._bronze_prefix,
            )
        if self._hes_vendor is HesVendor.ITRON:
            return create_itron_simulator_app(
                chaos_policy=self._profile.chaos_policy,
                bronze_storage=self._bronze_storage,
                bronze_prefix=self._bronze_prefix,
            )
        if self._hes_vendor is HesVendor.SIEMENS:
            return create_siemens_simulator_app(
                chaos_policy=self._profile.chaos_policy,
                bronze_storage=self._bronze_storage,
                bronze_prefix=self._bronze_prefix,
            )
        return create_zonos_simulator_app(
            chaos_policy=self._profile.chaos_policy,
            bronze_storage=self._bronze_storage,
            bronze_prefix=self._bronze_prefix,
        )

    def _chaos(self) -> ChaosEngine:
        return self._vendor_state.chaos

    def _idempotency(self) -> IdempotencyTracker:
        return self._vendor_state.idempotency

    def _received_vendor_requests(self) -> int:
        cmd_count = (
            self._command_state.dispatched_commands.total_count
            + self._command_state.cancelled_commands.total_count
        )
        if isinstance(self._vendor_state, LandisSimulatorState):
            return (
                self._vendor_state.extract_requests.total_count
                + self._vendor_state.command_requests.total_count
                + cmd_count
            )
        if isinstance(self._vendor_state, ItronSimulatorState):
            return self._vendor_state.operations.total_count + cmd_count
        return (
            self._vendor_state.extract_requests.total_count
            + self._vendor_state.command_requests.total_count
            + cmd_count
        )

    def _record_discovery_served(self, count: int) -> None:
        with self._lock:
            self._discovery_served += count

    @property
    def component_id(self) -> str:
        return self._component_id

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.HES

    @property
    def mount_path(self) -> str:
        return self._mount_path

    @property
    def hes_vendor(self) -> HesVendor:
        return self._hes_vendor

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def vendor_state(self) -> HesVendorState:
        return self._vendor_state

    @property
    def command_state(self) -> HesDeviceCommandState:
        return self._command_state

    def get_status(self) -> ComponentStatusSnapshot:
        with self._lock:
            profile = self._profile
            emitted = self._emitted_total
            outages_emitted = self._outages_emitted
            bronze_drops = self._bronze_drops_total
            emit_errors = self._emit_errors
            last_tick = self._last_tick_at_utc
            discovery_served = self._discovery_served
        return ComponentStatusSnapshot(
            component_id=self._component_id,
            kind=UtilityComponentKind.HES,
            mount_path=self._mount_path,
            load_profile=profile.load_profile,
            health_profile=profile.health_profile,
            events_per_minute=profile.events_per_minute,
            batch_size=profile.batch_size,
            page_size=profile.page_size,
            emitted_total=emitted,
            received_total=self._received_vendor_requests() + discovery_served,
            duplicate_attempts=self._idempotency().duplicate_attempts,
            fault_counts=self._chaos().snapshot_counts(),
            emit_errors=emit_errors,
            last_tick_at_utc=last_tick,
            outages_emitted=outages_emitted,
            bronze_drops_total=bronze_drops,
            discovery_records_served=discovery_served,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.HES,
                self._profile,
                update,
                seed=self._seed,
            )
            if upd_res.is_err:
                return Result.fail(upd_res.unwrap_err())
            new_profile, chaos_changed = upd_res.unwrap()
            self._profile = new_profile
            if chaos_changed:
                self._chaos().reset(new_profile.chaos_policy)
        return Result.ok(self.get_status())

    async def emit_tick(
        self,
        *,
        now_utc: datetime,
    ) -> Result[ComponentTickResult, DomainError]:
        ts = now_utc.astimezone(UTC)
        with self._lock:
            profile = self._profile
            if profile.load_profile is LoadProfile.PAUSED:
                self._last_tick_at_utc = ts
                return Result.ok(
                    ComponentTickResult(
                        component_id=self._component_id,
                        kind=UtilityComponentKind.HES,
                        load_profile=profile.load_profile,
                        health_profile=profile.health_profile,
                        emitted_count=0,
                        ticked_at_utc=ts,
                    )
                )
            self._tick_seq += 1
            tick_seq = self._tick_seq

        vendor_meters = self._registry.meter_serials_for_vendor(self._hes_vendor)
        if not vendor_meters:
            return Result.ok(
                ComponentTickResult(
                    component_id=self._component_id,
                    kind=UtilityComponentKind.HES,
                    load_profile=profile.load_profile,
                    health_profile=profile.health_profile,
                    emitted_count=0,
                    ticked_at_utc=ts,
                )
            )

        bronze_uris: list[str] = []
        errors: list[str] = []
        emitted_count = 0

        if self._bronze_storage is not None:
            drop_meters = vendor_meters[: min(len(vendor_meters), max(1, profile.batch_size))]
            payload_bytes, content_type, ext = await asyncio.to_thread(
                self._builder,
                drop_meters,
                ts - timedelta(hours=1),
                profile.error_injection,
            )
            drop_key = (
                f"{self._bronze_prefix}/{ts:%Y/%m/%d}/"
                f"sim_{self._hes_vendor.value}_{tick_seq:06d}.{ext}"
            )
            put_res = await self._bronze_storage.put_bytes(
                drop_key,
                payload_bytes,
                content_type=content_type,
            )
            if put_res.is_err:
                err = put_res.unwrap_err()
                errors.append(f"bronze_drop:{err.code}:{err.message}")
                logger.error(
                    "hes_sim_bronze_tick_failed",
                    component_id=self._component_id,
                    error_code=err.code,
                )
            else:
                bronze_uris.append(put_res.unwrap())
                emitted_count += len(drop_meters)

        outages_published = 0
        if self._outage_publisher is not None:
            outage_count = self._outage_count_for_load(profile)
            outage_payloads = self._build_outage_payloads(
                vendor_meters=vendor_meters,
                count=outage_count,
                tick_seq=tick_seq,
                now_utc=ts,
                is_critical=profile.load_profile is LoadProfile.CRITICAL,
            )
            pub_res = await self._outage_publisher.publish_outage_batch(
                topic=UtilityTopic.OUTAGES_REALTIME.value,
                payloads=outage_payloads,
                correlation_id=f"{self._component_id}-tick-{tick_seq:06d}",
            )
            if pub_res.is_err:
                err = pub_res.unwrap_err()
                errors.append(f"outage_publish:{err.code}:{err.message}")
                logger.error(
                    "hes_sim_outage_publish_failed",
                    component_id=self._component_id,
                    error_code=err.code,
                )
            else:
                outages_published = pub_res.unwrap().published_count
                emitted_count += outages_published

        with self._lock:
            self._emitted_total += emitted_count
            self._outages_emitted += outages_published
            self._bronze_drops_total += len(bronze_uris)
            self._emit_errors += len(errors)
            self._last_tick_at_utc = ts

        return Result.ok(
            ComponentTickResult(
                component_id=self._component_id,
                kind=UtilityComponentKind.HES,
                load_profile=profile.load_profile,
                health_profile=profile.health_profile,
                emitted_count=emitted_count,
                bronze_uris=tuple(bronze_uris),
                errors=tuple(errors),
                ticked_at_utc=ts,
            )
        )

    def _outage_count_for_load(self, profile: ComponentProfile) -> int:
        if profile.load_profile is LoadProfile.NORMAL:
            return min(2, profile.batch_size)
        if profile.load_profile is LoadProfile.PEAK:
            return min(10, profile.batch_size)
        return profile.batch_size

    def _build_outage_payloads(
        self,
        *,
        vendor_meters: tuple[str, ...],
        count: int,
        tick_seq: int,
        now_utc: datetime,
        is_critical: bool,
    ) -> list[JsonDict]:
        payloads: list[JsonDict] = []
        iso_ts = now_utc.isoformat()
        first_topo = self._registry.topology_for_meter(vendor_meters[0])
        burst_feeder = str(first_topo["feeder_id"]) if first_topo is not None else "FDR-NORTH-01"

        for idx in range(count):
            serial = vendor_meters[(tick_seq + idx) % len(vendor_meters)]
            topo = self._registry.topology_for_meter(serial)
            sp_id = str(topo["service_point_code"]) if topo is not None else f"SP-{idx + 1:05d}"
            xfmr_id = str(topo["transformer_id"]) if topo is not None else "TX-0101"
            feeder_id = (
                burst_feeder
                if is_critical
                else (str(topo["feeder_id"]) if topo is not None else "FDR-NORTH-01")
            )
            severity = (
                MeterEventSeverity.FEEDER.value
                if is_critical
                else (
                    MeterEventSeverity.TRANSFORMER.value
                    if idx % 5 == 0
                    else MeterEventSeverity.SINGLE_METER.value
                )
            )
            payloads.append(
                {
                    "external_outage_id": (
                        f"{self._component_id.upper()}-T{tick_seq:05d}-{idx + 1:05d}"
                    ),
                    "meter_serial": serial,
                    "hes_vendor": self._hes_vendor.value,
                    "event_type_code": IEC_61968_9_POWER_DOWN_EVENT_CODE,
                    "detected_at_utc": iso_ts,
                    "severity": severity,
                    "service_point_id": sp_id,
                    "transformer_id": xfmr_id,
                    "feeder_id": feeder_id,
                }
            )
        return payloads

    def reset(self) -> None:
        with self._lock:
            self._profile = resolve_default_profile(
                UtilityComponentKind.HES,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._chaos().reset(self._profile.chaos_policy)
            self._idempotency().reset()
            if isinstance(self._vendor_state, LandisSimulatorState):
                self._vendor_state.extract_requests.clear()
                self._vendor_state.command_requests.clear()
            elif isinstance(self._vendor_state, ItronSimulatorState):
                self._vendor_state.operations.clear()
                with self._vendor_state.wsse_nonce_lock:
                    self._vendor_state.seen_wsse_nonces.clear()
            else:
                self._vendor_state.extract_requests.clear()
                self._vendor_state.command_requests.clear()
            self._command_state.reset(
                default_behavior=default_command_behavior_for_vendor(self._hes_vendor)
            )
            self._emitted_total = 0
            self._outages_emitted = 0
            self._bronze_drops_total = 0
            self._emit_errors = 0
            self._tick_seq = 0
            self._discovery_served = 0
            self._last_tick_at_utc = None


def create_all_hes_components(
    *,
    registry: UtilityAssetRegistry,
    bronze_storage: ObjectStoragePort | None = None,
    outage_publisher: OutageBusPublisherPort | None = None,
    initial_load: LoadProfile = LoadProfile.NORMAL,
    initial_health: HealthProfile = HealthProfile.HEALTHY,
    seed: int = 42,
) -> tuple[HesComponentSimulator, ...]:
    """Instantiate all 4 isolated HES vendor simulator components sharing one UtilityAssetRegistry."""
    return tuple(
        HesComponentSimulator(
            hes_vendor=vendor,
            registry=registry,
            bronze_storage=bronze_storage,
            outage_publisher=outage_publisher,
            initial_load=initial_load,
            initial_health=initial_health,
            seed=seed + idx,
        )
        for idx, vendor in enumerate(
            (HesVendor.LANDIS_GYR, HesVendor.ITRON, HesVendor.SIEMENS, HesVendor.ZONOS)
        )
    )
