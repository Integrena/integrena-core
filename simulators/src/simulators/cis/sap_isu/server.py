"""SAP IS-U CIS / ERP simulator: paginated entity pull, OAuth2 expiry, HMAC webhooks, and OData receiver."""

from __future__ import annotations

import re
import threading
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from urllib.parse import quote, unquote

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import TargetSystem
from seedwork import DomainError, JsonDict, Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy
from simulators.common.discovery_routes import (
    BoundedRingBuffer,
    OAuthTokenState,
    attach_component_health_route,
    attach_entity_discovery_routes,
)
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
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
from simulators.common.ports import WebhookTransportPort
from simulators.common.webhook_dispatcher import SignedWebhookDispatcher
from simulators.common.world import UtilityAssetRegistry

_ODATA_KEY_RE = re.compile(r"\A\('((?:[^']|'')+)'\)\Z")
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_CIS_ENTITIES: tuple[str, ...] = ("Consumers", "Premises", "ServicePoints", "ServiceOrders")
_ORDER_TYPES: tuple[str, ...] = ("REMOTE_CONNECT", "REMOTE_DISCONNECT", "METER_SWAP")
DEFAULT_MAX_SAP_ENTITIES = 20_000


@dataclass(frozen=True)
class SapEntityRecord:
    """Recorded SAP IS-U OData entity created or patched."""

    sap_entity_id: str
    entity_set: str
    idempotency_key: str
    method: str
    payload: JsonDict


@dataclass(frozen=True)
class CisBillingStatusOverride:
    """Configurable live CIS billing-status flags for an account number."""

    account_number: str
    is_paid_in_full: bool = False
    is_life_support: bool = False
    is_critical_infrastructure: bool = False
    has_active_dispute_or_payment_plan: bool = False


@dataclass(frozen=True)
class CisBillingStatusRequestRecord:
    """Recorded live billing-status lookup received by the SAP IS-U simulator."""

    account_numbers: tuple[str, ...]
    correlation_id: str
    requested_at_utc: datetime


@dataclass
class SapIsuSimulatorState:
    """Inspectable per-instance state for SAP IS-U CIS/ERP simulator with bounded O(1) memory."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    oauth: OAuthTokenState = field(default_factory=OAuthTokenState)
    sap_entities: OrderedDict[str, SapEntityRecord] = field(default_factory=OrderedDict)
    sap_requests_log: BoundedRingBuffer[SapEntityRecord] = field(default_factory=BoundedRingBuffer)
    billing_overrides: OrderedDict[str, CisBillingStatusOverride] = field(
        default_factory=OrderedDict
    )
    billing_status_requests: BoundedRingBuffer[CisBillingStatusRequestRecord] = field(
        default_factory=BoundedRingBuffer
    )
    max_sap_entities: int = DEFAULT_MAX_SAP_ENTITIES
    _entities_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    def record_entity(self, key: str, rec: SapEntityRecord) -> None:
        with self._entities_lock:
            self.sap_entities[key] = rec
            self.sap_entities.move_to_end(key)
            while len(self.sap_entities) > self.max_sap_entities:
                self.sap_entities.popitem(last=False)

    def clear_entities(self) -> None:
        with self._entities_lock:
            self.sap_entities.clear()

    def set_billing_override(self, override: CisBillingStatusOverride) -> None:
        acct = override.account_number.strip()
        if acct:
            with self._entities_lock:
                self.billing_overrides[acct] = override
                self.billing_overrides.move_to_end(acct)
                while len(self.billing_overrides) > self.max_sap_entities:
                    self.billing_overrides.popitem(last=False)

    def get_billing_override(self, account_number: str) -> CisBillingStatusOverride | None:
        with self._entities_lock:
            return self.billing_overrides.get(account_number.strip())

    def clear_billing_overrides(self) -> None:
        with self._entities_lock:
            self.billing_overrides.clear()

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def _decode_odata_key(raw_entity_key: str) -> Result[str, JSONResponse]:
    decoded_segment = unquote(raw_entity_key)
    if _CONTROL_CHAR_RE.search(decoded_segment):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_ODATA_KEY",
                    "message": "OData entity key contains forbidden control characters.",
                },
            )
        )
    match = _ODATA_KEY_RE.fullmatch(decoded_segment)
    if match is None:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_ODATA_KEY",
                    "message": f"Malformed OData entity key segment: '{raw_entity_key}'",
                },
            )
        )
    return Result.ok(match.group(1).replace("''", "'"))


def _format_odata_entity_id(odata_base_path: str, entity_id: str) -> str:
    escaped = quote(entity_id.replace("'", "''"), safe="")
    return f"{odata_base_path}('{escaped}')"


def create_sap_isu_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    registry: UtilityAssetRegistry | None = None,
    require_auth: bool = False,
    auth_expire_every_n: int = 0,
    default_page_size_fn: Callable[[], int] | None = None,
    is_degraded_fn: Callable[[], bool] | None = None,
    on_request_served: Callable[[int], None] | None = None,
) -> tuple[FastAPI, SapIsuSimulatorState]:
    """Build a standalone FastAPI ASGI simulator for SAP IS-U CIS/ERP OData & discovery endpoints."""
    state = SapIsuSimulatorState(
        chaos=ChaosEngine(chaos_policy),
        oauth=OAuthTokenState(
            require_auth=require_auth,
            expire_every_n=auth_expire_every_n,
        ),
    )
    app = FastAPI(title="Integrena SAP IS-U CIS/ERP Simulator")
    attach_component_health_route(app, component_id="cis_sap_isu", chaos=state.chaos)

    if registry is not None:
        attach_entity_discovery_routes(
            app,
            vendor_label=TargetSystem.SAP_ISU.value.upper(),
            registry=registry,
            chaos=state.chaos,
            allowed_entities=_CIS_ENTITIES,
            default_page_size_fn=default_page_size_fn or (lambda: 25),
            is_degraded_fn=is_degraded_fn or (lambda: False),
            oauth_state=state.oauth,
            on_request_served=on_request_served,
        )

    async def _handle_sap_create(
        *,
        request: Request,
        entity_set: str,
        id_field: str,
        prefix: str,
        odata_base_path: str,
        idempotency_key: str,
    ) -> Response:
        auth_err = state.oauth.check_request(request)
        if auth_err is not None:
            return auth_err
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label=TargetSystem.SAP_ISU.value.upper(),
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix=prefix,
        )
        entity_header = _format_odata_entity_id(odata_base_path, reservation.ack_id)
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={"d": {id_field: reservation.ack_id, "Duplicate": True}},
                headers={"OData-EntityId": entity_header},
            )

        try:
            rec = SapEntityRecord(
                sap_entity_id=reservation.ack_id,
                entity_set=entity_set,
                idempotency_key=idempotency_key,
                method="POST",
                payload=body,
            )
            state.record_entity(f"{entity_set}:{reservation.ack_id}", rec)
            state.sap_requests_log.append(rec)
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
            status_code=201,
            content={"d": {id_field: reservation.ack_id, "Status": "CREATED"}},
            headers={"OData-EntityId": entity_header},
        )

    async def _handle_sap_patch(
        *,
        request: Request,
        entity_set: str,
        entity_key: str,
        odata_base_path: str,
        idempotency_key: str,
    ) -> Response:
        auth_err = state.oauth.check_request(request)
        if auth_err is not None:
            return auth_err
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label=TargetSystem.SAP_ISU.value.upper(),
        )
        if fault is not None:
            return fault

        key_res = _decode_odata_key(entity_key)
        if key_res.is_err:
            return key_res.unwrap_err()
        clean_key = key_res.unwrap()

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        reservation = await state.idempotency.reserve_existing_value(
            idempotency_key=idempotency_key,
            value=clean_key,
        )
        entity_header = _format_odata_entity_id(odata_base_path, reservation.ack_id)
        if reservation.is_duplicate:
            return Response(
                status_code=204,
                headers={"OData-EntityId": entity_header},
            )

        try:
            rec = SapEntityRecord(
                sap_entity_id=clean_key,
                entity_set=entity_set,
                idempotency_key=idempotency_key,
                method="PATCH",
                payload=body,
            )
            state.record_entity(f"{entity_set}:{clean_key}", rec)
            state.sap_requests_log.append(rec)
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

        return Response(
            status_code=204,
            headers={"OData-EntityId": entity_header},
        )

    @app.post("/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders")
    async def sap_create_service_order(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_create(
            request=request,
            entity_set="ServiceOrders",
            id_field="ServiceOrderId",
            prefix="SAP-SO",
            odata_base_path="/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders",
            idempotency_key=idempotency_key,
        )

    @app.patch("/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders{entity_key:path}")
    async def sap_patch_service_order(
        entity_key: str,
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_patch(
            request=request,
            entity_set="ServiceOrders",
            entity_key=entity_key,
            odata_base_path="/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders",
            idempotency_key=idempotency_key,
        )

    @app.post("/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders")
    async def sap_create_work_order(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_create(
            request=request,
            entity_set="WorkOrders",
            id_field="WorkOrderId",
            prefix="SAP-WO",
            odata_base_path="/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders",
            idempotency_key=idempotency_key,
        )

    @app.patch("/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders{entity_key:path}")
    async def sap_patch_work_order(
        entity_key: str,
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_patch(
            request=request,
            entity_set="WorkOrders",
            entity_key=entity_key,
            odata_base_path="/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders",
            idempotency_key=idempotency_key,
        )

    @app.post("/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices")
    async def sap_create_device(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_create(
            request=request,
            entity_set="Devices",
            id_field="DeviceId",
            prefix="SAP-DEV",
            odata_base_path="/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices",
            idempotency_key=idempotency_key,
        )

    @app.patch("/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices{entity_key:path}")
    async def sap_patch_device(
        entity_key: str,
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        return await _handle_sap_patch(
            request=request,
            entity_set="Devices",
            entity_key=entity_key,
            odata_base_path="/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices",
            idempotency_key=idempotency_key,
        )

    @app.post("/accounts/billing-status")
    async def lookup_billing_status(
        request: Request,
        x_correlation_id: str = Header(default="", alias="X-Correlation-Id"),
    ) -> Response:
        auth_err = state.oauth.check_request(request)
        if auth_err is not None:
            return auth_err
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label=TargetSystem.SAP_ISU.value.upper(),
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        raw_accounts = body.get("account_numbers")
        if not isinstance(raw_accounts, list) or not all(
            isinstance(item, str) for item in raw_accounts
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_ACCOUNT_NUMBERS",
                    "message": "Field 'account_numbers' must be a list of account strings.",
                },
            )
        cleaned_accounts = tuple(
            dict.fromkeys(
                item.strip() for item in raw_accounts if isinstance(item, str) and item.strip()
            )
        )
        state.billing_status_requests.append(
            CisBillingStatusRequestRecord(
                account_numbers=cleaned_accounts,
                correlation_id=x_correlation_id.strip(),
                requested_at_utc=datetime.now(UTC),
            )
        )

        results: list[JsonDict] = []
        for acct in cleaned_accounts:
            override = state.get_billing_override(acct)
            if override is not None:
                results.append(
                    {
                        "account_number": acct,
                        "is_paid_in_full": override.is_paid_in_full,
                        "is_life_support": override.is_life_support,
                        "is_critical_infrastructure": override.is_critical_infrastructure,
                        "has_active_dispute_or_payment_plan": (
                            override.has_active_dispute_or_payment_plan
                        ),
                    }
                )
            else:
                results.append(
                    {
                        "account_number": acct,
                        "is_paid_in_full": False,
                        "is_life_support": False,
                        "is_critical_infrastructure": False,
                        "has_active_dispute_or_payment_plan": False,
                    }
                )
        return JSONResponse(status_code=200, content={"accounts": results})

    @app.post("/sim/billing-overrides")
    async def configure_billing_overrides(request: Request) -> Response:
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()
        raw_list = body.get("overrides")
        if not isinstance(raw_list, list):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_OVERRIDES",
                    "message": "Field 'overrides' must be a list of account override objects.",
                },
            )
        parsed_overrides: list[CisBillingStatusOverride] = []
        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_OVERRIDES",
                        "message": f"overrides[{idx}] must be an object.",
                    },
                )
            raw_acct = item.get("account_number")
            if not isinstance(raw_acct, str) or not raw_acct.strip():
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_ACCOUNT_NUMBER",
                        "message": f"overrides[{idx}].account_number must be a non-empty string.",
                    },
                )
            bool_vals: dict[str, bool] = {}
            for bool_key in (
                "is_paid_in_full",
                "is_life_support",
                "is_critical_infrastructure",
                "has_active_dispute_or_payment_plan",
            ):
                raw_val = item.get(bool_key, False)
                if not isinstance(raw_val, bool):
                    return JSONResponse(
                        status_code=400,
                        content={
                            "error": "INVALID_OVERRIDE_BOOLEAN",
                            "message": f"Field '{bool_key}' for account '{raw_acct}' must be a boolean.",
                        },
                    )
                bool_vals[bool_key] = raw_val
            parsed_overrides.append(
                CisBillingStatusOverride(
                    account_number=raw_acct.strip(),
                    is_paid_in_full=bool_vals["is_paid_in_full"],
                    is_life_support=bool_vals["is_life_support"],
                    is_critical_infrastructure=bool_vals["is_critical_infrastructure"],
                    has_active_dispute_or_payment_plan=bool_vals[
                        "has_active_dispute_or_payment_plan"
                    ],
                )
            )
        for ov in parsed_overrides:
            state.set_billing_override(ov)
        return JSONResponse(status_code=200, content={"applied": len(parsed_overrides)})

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "component": "cis_sap_isu",
                "odata_requests": state.sap_requests_log.total_count,
                "billing_status_requests": state.billing_status_requests.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "oauth_tokens_issued": state.oauth.issued_count,
                "oauth_expired_401s": state.oauth.expired_401_count,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state


class SapIsuCisComponent:
    """Independent SAP IS-U CIS simulator implementing UtilitySimulatorComponentPort."""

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
        seed: int = 101,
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
            UtilityComponentKind.CIS,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._emitted_total = 0
        self._webhooks_delivered = 0
        self._emit_errors = 0
        self._discovery_served = 0
        self._tick_seq = 0
        self._last_tick_at_utc: datetime | None = None

        app, state = create_sap_isu_simulator_app(
            chaos_policy=self._profile.chaos_policy,
            registry=self._registry,
            require_auth=require_auth,
            auth_expire_every_n=self._profile.auth_expire_every_n,
            default_page_size_fn=lambda: self._profile.page_size,
            is_degraded_fn=lambda: self._profile.health_profile is HealthProfile.DEGRADED,
            on_request_served=self._record_discovery_served,
        )
        self._app = app
        self._state = state

    def _record_discovery_served(self, count: int) -> None:
        with self._lock:
            self._discovery_served += count

    @property
    def component_id(self) -> str:
        return "cis_sap_isu"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.CIS

    @property
    def mount_path(self) -> str:
        return "/cis/sap-isu"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def state(self) -> SapIsuSimulatorState:
        return self._state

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
            received_total=(
                self._state.sap_requests_log.total_count
                + self._state.billing_status_requests.total_count
                + discovery_served
            ),
            duplicate_attempts=self._state.duplicate_delivery_attempts,
            fault_counts=self._state.chaos.snapshot_counts(),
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
                UtilityComponentKind.CIS,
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
                self._state.chaos.reset(new_profile.chaos_policy)
            self._state.oauth.set_expire_every_n(new_profile.auth_expire_every_n)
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
        if not serials:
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

        records: list[JsonDict] = []
        iso_ts = ts.isoformat()
        for idx in range(profile.batch_size):
            serial = serials[(tick_seq + idx) % len(serials)]
            topo = self._registry.topology_for_meter(serial)
            sp_code = str(topo["service_point_code"]) if topo is not None else f"SP-{idx + 1:05d}"
            order_rec: JsonDict = {
                "external_order_id": f"CIS-SO-SIM-T{tick_seq:05d}-{idx + 1:04d}",
                "service_point_id": sp_code,
                "order_type": _ORDER_TYPES[(tick_seq + idx) % len(_ORDER_TYPES)],
                "status": "VALIDATED",
                "meter_serial": serial,
                "requested_at_utc": iso_ts,
                "updated_at_utc": iso_ts,
            }
            self._registry.record_mutation("ServiceOrders", order_rec, recorded_at_utc=ts)
            records.append(order_rec)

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
                UtilityComponentKind.CIS,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._target_webhook_url = self._initial_target_webhook_url
            self._webhook_secret = self._initial_webhook_secret
            self._state.chaos.reset(self._profile.chaos_policy)
            self._state.idempotency.reset()
            self._state.oauth.reset(expire_every_n=self._profile.auth_expire_every_n)
            self._state.clear_entities()
            self._state.sap_requests_log.clear()
            self._state.clear_billing_overrides()
            self._state.billing_status_requests.clear()
            self._emitted_total = 0
            self._webhooks_delivered = 0
            self._emit_errors = 0
            self._discovery_served = 0
            self._tick_seq = 0
            self._last_tick_at_utc = None
