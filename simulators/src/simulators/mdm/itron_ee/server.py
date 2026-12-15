"""Itron Enterprise Edition (EE) MDM SOAP simulator with hardened XML validation, SOAP chaos & idempotency."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime

import lxml.etree as etree
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from seedwork import DomainError, Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy, FaultMode
from simulators.common.discovery_routes import (
    BoundedRingBuffer,
    attach_component_health_route,
)
from simulators.common.http_helpers import IDEMPOTENCY_KEY_HEADER, IdempotencyTracker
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

DEFAULT_MAX_SOAP_REQUEST_BYTES = 4 * 1024 * 1024  # 4 MiB
_SOAP_1_1_NS = "http://schemas.xmlsoap.org/soap/envelope/"
_MULTISPEAK_NS = "http://www.multispeak.org/Version_4.1_Release"

_ITRON_EE_SOAP_ACK_TEMPLATE = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" '
    'xmlns:ms="http://www.multispeak.org/Version_4.1_Release">'
    "<soapenv:Body>"
    "<ms:InitiateMeterReadingsResponse>"
    "<ms:TransactionID>{ack_id}</ms:TransactionID>"
    "<ms:Status>ACCEPTED</ms:Status>"
    "</ms:InitiateMeterReadingsResponse>"
    "</soapenv:Body>"
    "</soapenv:Envelope>"
)


def _build_soap_fault(reason: str, *, fault_code: str = "soapenv:Client") -> bytes:
    nsmap = {"soapenv": _SOAP_1_1_NS, "ms": _MULTISPEAK_NS}
    env = etree.Element(f"{{{_SOAP_1_1_NS}}}Envelope", nsmap=nsmap)
    body = etree.SubElement(env, f"{{{_SOAP_1_1_NS}}}Body")
    fault = etree.SubElement(body, f"{{{_SOAP_1_1_NS}}}Fault")
    code = etree.SubElement(fault, "faultcode")
    code.text = fault_code
    msg = etree.SubElement(fault, "faultstring")
    msg.text = reason
    return bytes(etree.tostring(env, xml_declaration=True, encoding="UTF-8"))


def _build_vendor_error_envelope(reason: str) -> bytes:
    nsmap = {"soapenv": _SOAP_1_1_NS, "ms": _MULTISPEAK_NS}
    env = etree.Element(f"{{{_SOAP_1_1_NS}}}Envelope", nsmap=nsmap)
    body = etree.SubElement(env, f"{{{_SOAP_1_1_NS}}}Body")
    resp = etree.SubElement(body, f"{{{_MULTISPEAK_NS}}}InitiateMeterReadingsResponse")
    err_obj = etree.SubElement(resp, f"{{{_MULTISPEAK_NS}}}ErrorObject")
    err_str = etree.SubElement(err_obj, f"{{{_MULTISPEAK_NS}}}errorString")
    err_str.text = f"ITRON_EE_VENDOR_ERROR: {reason}"
    return bytes(etree.tostring(env, xml_declaration=True, encoding="UTF-8"))


def _validate_soap_xml_body(raw_body: bytes) -> str | None:
    """Validate XML well-formedness while strictly blocking DTD/XXE attacks."""
    if not raw_body.strip():
        return "Empty SOAP request body"
    parser = etree.XMLParser(
        resolve_entities=False,
        no_network=True,
        recover=False,
        dtd_validation=False,
        load_dtd=False,
        huge_tree=False,
    )
    try:
        root = etree.fromstring(raw_body, parser=parser)
    except etree.XMLSyntaxError as exc:
        return f"Malformed SOAP XML body: {exc}"
    docinfo = root.getroottree().docinfo
    if docinfo.internalDTD is not None or docinfo.externalDTD is not None or bool(docinfo.doctype):
        return "Forbidden XML DOCTYPE / DTD declaration rejected"
    return None


@dataclass(frozen=True)
class ItronEeSoapReceiptRecord:
    """Recorded Itron EE SOAP delivery receipt."""

    ack_id: str
    idempotency_key: str
    payload_bytes_len: int
    received_at_utc: datetime


@dataclass
class ItronEeMdmSimulatorState:
    """Inspectable per-instance state for Itron EE MDM SOAP simulator."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    soap_receipts: BoundedRingBuffer[ItronEeSoapReceiptRecord] = field(
        default_factory=BoundedRingBuffer
    )
    max_request_bytes: int = DEFAULT_MAX_SOAP_REQUEST_BYTES

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def create_itron_ee_mdm_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    max_request_bytes: int = DEFAULT_MAX_SOAP_REQUEST_BYTES,
) -> tuple[FastAPI, ItronEeMdmSimulatorState]:
    """Build a standalone FastAPI ASGI simulator for Itron EE SOAP receiver."""
    state = ItronEeMdmSimulatorState(
        chaos=ChaosEngine(chaos_policy),
        max_request_bytes=max_request_bytes,
    )
    app = FastAPI(title="Integrena Itron EE MDM SOAP Simulator")
    attach_component_health_route(app, component_id="mdm_itron_ee", chaos=state.chaos)

    @app.post("/soap")
    async def receive_soap(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        raw_body = await request.body()
        if len(raw_body) > state.max_request_bytes:
            return Response(
                content=_build_soap_fault(
                    f"SOAP request exceeds max_request_bytes ({state.max_request_bytes})",
                    fault_code="soapenv:Client",
                ),
                status_code=413,
                media_type="text/xml; charset=utf-8",
            )
        xml_error = _validate_soap_xml_body(raw_body)
        if xml_error is not None:
            return Response(
                content=_build_soap_fault(xml_error, fault_code="soapenv:Client"),
                status_code=400,
                media_type="text/xml; charset=utf-8",
            )

        decision = state.chaos.evaluate()
        if decision.mode in (FaultMode.RATE_LIMIT_429, FaultMode.UNAVAILABLE_503):
            headers = (
                {"Retry-After": str(decision.retry_after_seconds)}
                if decision.retry_after_seconds is not None
                else {}
            )
            return Response(
                content=_build_soap_fault(decision.reason, fault_code="soapenv:Server"),
                status_code=decision.http_status,
                media_type="text/xml; charset=utf-8",
                headers=headers,
            )
        if decision.mode is FaultMode.MALFORMED_BODY:
            return Response(
                content=b'<?xml version="1.0"?><soapenv:Envelope><soapenv:Body',
                status_code=200,
                media_type="text/xml; charset=utf-8",
            )
        if decision.mode is FaultMode.VENDOR_ERROR:
            return Response(
                content=_build_vendor_error_envelope(decision.reason),
                status_code=200,
                media_type="text/xml; charset=utf-8",
            )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="ITRON-EE-ACK",
        )
        if reservation.is_duplicate:
            xml_body = _ITRON_EE_SOAP_ACK_TEMPLATE.format(ack_id=reservation.ack_id)
            return Response(
                content=xml_body,
                status_code=200,
                media_type="text/xml; charset=utf-8",
            )
        try:
            state.soap_receipts.append(
                ItronEeSoapReceiptRecord(
                    ack_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    payload_bytes_len=len(raw_body),
                    received_at_utc=datetime.now(UTC),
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

        xml_body = _ITRON_EE_SOAP_ACK_TEMPLATE.format(ack_id=reservation.ack_id)
        return Response(
            content=xml_body,
            status_code=200,
            media_type="text/xml; charset=utf-8",
        )

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "component": "mdm_itron_ee",
                "soap_receipts": state.soap_receipts.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state


class ItronEeMdmComponent:
    """Independent Itron EE MDM utility app simulator implementing UtilitySimulatorComponentPort."""

    def __init__(
        self,
        *,
        initial_load: LoadProfile = LoadProfile.NORMAL,
        initial_health: HealthProfile = HealthProfile.HEALTHY,
        seed: int = 402,
    ) -> None:
        self._initial_load = initial_load
        self._initial_health = initial_health
        self._seed = seed
        self._lock = threading.Lock()
        self._profile = resolve_default_profile(
            UtilityComponentKind.MDM,
            initial_load,
            initial_health,
            seed=seed,
        )
        self._last_tick_at_utc: datetime | None = None
        app, state = create_itron_ee_mdm_simulator_app(chaos_policy=self._profile.chaos_policy)
        self._app = app
        self._state = state

    @property
    def component_id(self) -> str:
        return "mdm_itron_ee"

    @property
    def kind(self) -> UtilityComponentKind:
        return UtilityComponentKind.MDM

    @property
    def mount_path(self) -> str:
        return "/mdm/itron-ee"

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def state(self) -> ItronEeMdmSimulatorState:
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
            received_total=self._state.soap_receipts.total_count,
            duplicate_attempts=self._state.duplicate_delivery_attempts,
            fault_counts=self._state.chaos.snapshot_counts(),
            emit_errors=0,
            last_tick_at_utc=last_tick,
            mdm_batches_received=self._state.soap_receipts.total_count,
        )

    def configure(
        self,
        update: ComponentModeUpdate,
    ) -> Result[ComponentStatusSnapshot, DomainError]:
        with self._lock:
            upd_res = resolve_updated_profile(
                UtilityComponentKind.MDM,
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
                UtilityComponentKind.MDM,
                self._initial_load,
                self._initial_health,
                seed=self._seed,
            )
            self._state.chaos.reset(self._profile.chaos_policy)
            self._state.idempotency.reset()
            self._state.soap_receipts.clear()
            self._last_tick_at_utc = None
