"""Open/Closed ComponentSimulatorRegistry orchestrating all independent utility app simulators."""

from __future__ import annotations

import threading
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from fastapi import FastAPI

from ami.ports.storage import ObjectStoragePort
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError
from simulators.cis.sap_isu import SapIsuCisComponent
from simulators.common.operating_mode import (
    ComponentModeUpdate,
    ComponentStatusSnapshot,
    ComponentTickResult,
    HealthProfile,
    LoadProfile,
)
from simulators.common.ports import (
    ExtractionTriggerPort,
    OutageBusPublisherPort,
    UtilitySimulatorComponentPort,
    WebhookTransportPort,
)
from simulators.common.world import FleetScale, UtilityAssetRegistry
from simulators.eam.maximo import MaximoEamComponent
from simulators.gis.esri import EsriGisComponent
from simulators.hes import create_all_hes_components
from simulators.mdm import ItronEeMdmComponent, OracleMdmComponent
from simulators.oms import CoreOmsComponent


@dataclass(frozen=True)
class RegisteredComponent:
    """Binding of one UtilitySimulatorComponentPort and its isolated FastAPI ASGI app."""

    component: UtilitySimulatorComponentPort
    app: FastAPI


@dataclass(frozen=True)
class ReconciliationReport:
    """Lane-specific zero-loss and idempotency scorecard across every registered utility simulator."""

    components: tuple[ComponentStatusSnapshot, ...]
    outages_emitted: int
    oms_outages_received: int
    bronze_drops_total: int
    mdm_batches_received: int
    webhooks_delivered: int
    discovery_records_served: int
    total_duplicate_attempts: int
    total_emit_errors: int
    max_detection_latency_ms: float
    zero_duplicates_verified: bool
    healthy_reconciliation: bool

    def to_json_dict(self) -> JsonDict:
        return {
            "lanes": {
                "outages_emitted": self.outages_emitted,
                "oms_outages_received": self.oms_outages_received,
                "bronze_drops_total": self.bronze_drops_total,
                "mdm_batches_received": self.mdm_batches_received,
                "webhooks_delivered": self.webhooks_delivered,
                "discovery_records_served": self.discovery_records_served,
            },
            "total_duplicate_attempts": self.total_duplicate_attempts,
            "total_emit_errors": self.total_emit_errors,
            "max_detection_latency_ms": round(self.max_detection_latency_ms, 3),
            "zero_duplicates_verified": self.zero_duplicates_verified,
            "healthy_reconciliation": self.healthy_reconciliation,
            "components": [snap.to_json_dict() for snap in self.components],
        }


class ComponentSimulatorRegistry:
    """Open/Closed registry managing isolated utility app simulators and reconciliation telemetry."""

    def __init__(self, *, asset_registry: UtilityAssetRegistry) -> None:
        self._asset_registry = asset_registry
        self._lock = threading.RLock()
        self._entries: dict[str, RegisteredComponent] = {}

    @property
    def asset_registry(self) -> UtilityAssetRegistry:
        return self._asset_registry

    def register(
        self,
        component: UtilitySimulatorComponentPort,
        app: FastAPI,
    ) -> Result[None, DomainError]:
        with self._lock:
            if component.component_id in self._entries:
                return Result.fail(
                    ValidationError(
                        code="DUPLICATE_SIMULATOR_COMPONENT",
                        message=f"Simulator component '{component.component_id}' is already registered.",
                        remediation_hint="Use unique component_id values per utility app simulator.",
                    )
                )
            self._entries[component.component_id] = RegisteredComponent(
                component=component,
                app=app,
            )
            return Result.ok(None)

    def entries(self) -> tuple[RegisteredComponent, ...]:
        with self._lock:
            return tuple(self._entries.values())

    def component_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._entries.keys())

    def get(self, component_id: str) -> Result[RegisteredComponent, DomainError]:
        with self._lock:
            entry = self._entries.get(component_id)
            if entry is None:
                return Result.fail(
                    NotFoundError(
                        code="SIMULATOR_COMPONENT_NOT_FOUND",
                        message=f"Unknown simulator component '{component_id}'.",
                        remediation_hint=(
                            f"Use one of: {', '.join(sorted(self._entries.keys()))}."
                        ),
                    )
                )
            return Result.ok(entry)

    def list_snapshots(self) -> tuple[ComponentStatusSnapshot, ...]:
        with self._lock:
            return tuple(entry.component.get_status() for entry in self._entries.values())

    def configure_component(
        self,
        component_id: str,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        entry_res = self.get(component_id)
        if entry_res.is_err:
            return Result.fail(entry_res.unwrap_err())
        return entry_res.unwrap().component.configure(update)

    def bulk_configure(
        self,
        updates: Mapping[str, ComponentModeUpdate],
    ) -> Result[tuple[ComponentStatusSnapshot, ...], DomainError]:
        """Atomically validate all target component IDs & updates before applying any mutation."""
        if not updates:
            return Result.fail(
                ValidationError(
                    code="EMPTY_BULK_UPDATE",
                    message="bulk_configure requires at least one component update.",
                    remediation_hint="Provide a non-empty mapping of component_id -> ComponentModeUpdate.",
                )
            )
        with self._lock:
            validated: list[tuple[UtilitySimulatorComponentPort, ComponentModeUpdate]] = []
            for comp_id, upd in updates.items():
                entry_res = self.get(comp_id)
                if entry_res.is_err:
                    return Result.fail(entry_res.unwrap_err())
                comp = entry_res.unwrap().component
                cur = comp.get_status()
                check = upd.resolve_modes(
                    current_load=cur.load_profile,
                    current_health=cur.health_profile,
                )
                if check.is_err:
                    return Result.fail(check.unwrap_err())
                validated.append((comp, upd))

            snapshots: list[ComponentStatusSnapshot] = []
            for comp, upd in validated:
                res = comp.configure(upd)
                if res.is_err:
                    return Result.fail(res.unwrap_err())
                snapshots.append(res.unwrap())
            return Result.ok(tuple(snapshots))

    async def tick_component(
        self,
        component_id: str,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ComponentTickResult, DomainError]:
        entry_res = self.get(component_id)
        if entry_res.is_err:
            return Result.fail(entry_res.unwrap_err())
        ts = (now_utc or datetime.now(UTC)).astimezone(UTC)
        return await entry_res.unwrap().component.emit_tick(now_utc=ts)

    def reconcile(self) -> ReconciliationReport:
        snapshots = self.list_snapshots()
        outages_emitted = sum(s.outages_emitted for s in snapshots)
        oms_outages_received = sum(s.oms_outages_received for s in snapshots)
        bronze_drops = sum(s.bronze_drops_total for s in snapshots)
        mdm_batches = sum(s.mdm_batches_received for s in snapshots)
        webhooks = sum(s.webhooks_delivered for s in snapshots)
        discovery = sum(s.discovery_records_served for s in snapshots)
        total_dups = sum(s.duplicate_attempts for s in snapshots)
        total_errors = sum(s.emit_errors for s in snapshots)
        max_latency = max((s.max_detection_latency_ms for s in snapshots), default=0.0)
        outage_lane_balanced = outages_emitted == oms_outages_received
        return ReconciliationReport(
            components=snapshots,
            outages_emitted=outages_emitted,
            oms_outages_received=oms_outages_received,
            bronze_drops_total=bronze_drops,
            mdm_batches_received=mdm_batches,
            webhooks_delivered=webhooks,
            discovery_records_served=discovery,
            total_duplicate_attempts=total_dups,
            total_emit_errors=total_errors,
            max_detection_latency_ms=max_latency,
            zero_duplicates_verified=total_dups == 0,
            healthy_reconciliation=(total_dups == 0 and total_errors == 0 and outage_lane_balanced),
        )

    def reset_all(self) -> None:
        with self._lock:
            self._asset_registry.reset()
            for entry in self._entries.values():
                entry.component.reset()


def build_default_utility_suite(
    *,
    scale: FleetScale = FleetScale.STANDARD,
    seed: int = 42,
    bronze_storage: ObjectStoragePort | None = None,
    claim_storage: ObjectStoragePort | None = None,
    outage_publisher: OutageBusPublisherPort | None = None,
    webhook_transport: WebhookTransportPort | None = None,
    extraction_trigger: ExtractionTriggerPort | None = None,
    require_cis_auth: bool = False,
    initial_load: LoadProfile = LoadProfile.NORMAL,
    initial_health: HealthProfile = HealthProfile.HEALTHY,
) -> ComponentSimulatorRegistry:
    """Build the complete 10-component Modular Utility Simulator Suite backed by one UtilityAssetRegistry."""
    asset_registry = UtilityAssetRegistry(scale=scale, seed=seed)
    suite = ComponentSimulatorRegistry(asset_registry=asset_registry)

    for hes_comp in create_all_hes_components(
        registry=asset_registry,
        bronze_storage=bronze_storage,
        outage_publisher=outage_publisher,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed,
    ):
        suite.register(hes_comp, hes_comp.app).unwrap()

    cis = SapIsuCisComponent(
        registry=asset_registry,
        webhook_transport=webhook_transport,
        require_auth=require_cis_auth,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 100,
    )
    suite.register(cis, cis.app).unwrap()

    gis = EsriGisComponent(
        registry=asset_registry,
        webhook_transport=webhook_transport,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 200,
    )
    suite.register(gis, gis.app).unwrap()

    eam = MaximoEamComponent(
        registry=asset_registry,
        webhook_transport=webhook_transport,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 300,
    )
    suite.register(eam, eam.app).unwrap()

    mdm_oracle = OracleMdmComponent(
        registry=asset_registry,
        claim_storage=claim_storage or bronze_storage,
        extraction_trigger=extraction_trigger,
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 400,
    )
    suite.register(mdm_oracle, mdm_oracle.app).unwrap()

    mdm_itron_ee = ItronEeMdmComponent(
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 401,
    )
    suite.register(mdm_itron_ee, mdm_itron_ee.app).unwrap()

    oms = CoreOmsComponent(
        initial_load=initial_load,
        initial_health=initial_health,
        seed=seed + 500,
    )
    suite.register(oms, oms.app).unwrap()

    return suite
