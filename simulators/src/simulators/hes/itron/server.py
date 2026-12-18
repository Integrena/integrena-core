"""FastAPI ASGI MultiSpeak SOAP 1.1/1.2 + OASIS WS-Security simulator for Itron OpenWay HES."""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import hmac
import re
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import UTC, datetime

import lxml.etree as etree
import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import HesVendor
from http_client.soap import (
    WsSecurityPasswordMode,
    WsSecurityUsernameToken,
)
from seedwork import Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy, FaultMode
from simulators.common.discovery_routes import (
    BoundedRingBuffer,
    attach_component_health_route,
)
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    validate_bronze_prefix,
    validate_safe_key_segment,
)
from simulators.common.payload_spec import IntervalGenerationSpec
from simulators.hes.itron.generator import generate_multispeak_xml_bytes
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)

_SOAP_1_1_NS = "http://schemas.xmlsoap.org/soap/envelope/"
_SOAP_1_2_NS = "http://www.w3.org/2003/05/soap-envelope"
_MULTISPEAK_NS = "http://www.multispeak.org/Version_4.1_Release"
_WSSE_NS = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"
_WSU_NS = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd"
_PASSWORD_DIGEST_TYPE = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest"
_XML_NCNAME_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_.-]*\Z")
DEFAULT_MAX_SOAP_REQUEST_BYTES = 4 * 1024 * 1024  # 4 MiB
DEFAULT_MAX_WSSE_NONCES = 20_000


@dataclass(frozen=True)
class ItronSoapOperationRecord:
    """Recorded MultiSpeak SOAP operation received by the Itron simulator."""

    ack_id: str
    operation_name: str
    transaction_id: str
    idempotency_key: str
    had_ws_security: bool
    meter_ids: tuple[str, ...]
    dropped_bronze_uri: str | None = None


@dataclass
class ItronSimulatorState:
    """Inspectable per-instance Itron SOAP simulator state with bounded O(1) memory."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    require_ws_security: bool = False
    expected_ws_security: WsSecurityUsernameToken | None = None
    seen_wsse_nonces: OrderedDict[str, float] = field(default_factory=OrderedDict)
    wsse_nonce_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    operations: BoundedRingBuffer[ItronSoapOperationRecord] = field(
        default_factory=BoundedRingBuffer
    )
    max_request_bytes: int = DEFAULT_MAX_SOAP_REQUEST_BYTES
    max_drop_intervals: int = 96
    max_wsse_nonces: int = DEFAULT_MAX_WSSE_NONCES

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def _local_name(tag: str) -> str:
    if "}" in tag:
        return tag.split("}", 1)[1]
    return tag


def _soap_content_type(soap_ns: str) -> str:
    if soap_ns == _SOAP_1_2_NS:
        return "application/soap+xml; charset=utf-8"
    return "text/xml; charset=utf-8"


def _parse_soap_iso_utc(raw: str, *, field_name: str) -> Result[datetime, str]:
    try:
        parsed = datetime.fromisoformat(raw.strip())
    except ValueError:
        return Result.fail(f"Field '{field_name}' is not a valid ISO-8601 timestamp")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return Result.fail(f"Field '{field_name}' must include an explicit UTC timezone offset")
    return Result.ok(parsed.astimezone(UTC))


def _build_soap_envelope(*, soap_ns: str, body_child: etree._Element) -> bytes:
    nsmap = {"soap": soap_ns, "mr": _MULTISPEAK_NS}
    env = etree.Element(f"{{{soap_ns}}}Envelope", nsmap=nsmap)
    body = etree.SubElement(env, f"{{{soap_ns}}}Body")
    body.append(body_child)
    return bytes(etree.tostring(env, xml_declaration=True, encoding="UTF-8"))


def _build_soap_fault_bytes(*, soap_ns: str, reason: str) -> bytes:
    fault = etree.Element(f"{{{soap_ns}}}Fault")
    if soap_ns == _SOAP_1_2_NS:
        code = etree.SubElement(fault, f"{{{soap_ns}}}Code")
        val = etree.SubElement(code, f"{{{soap_ns}}}Value")
        val.text = "soap:Sender"
        reason_el = etree.SubElement(fault, f"{{{soap_ns}}}Reason")
        text_el = etree.SubElement(reason_el, f"{{{soap_ns}}}Text")
        text_el.set("{http://www.w3.org/XML/1998/namespace}lang", "en")
        text_el.text = reason
    else:
        faultcode = etree.SubElement(fault, "faultcode")
        faultcode.text = "soap:Client"
        faultstring = etree.SubElement(fault, "faultstring")
        faultstring.text = reason
    return _build_soap_envelope(soap_ns=soap_ns, body_child=fault)


def _detect_request_soap_ns(content_type: str) -> str:
    if "text/xml" in content_type.lower():
        return _SOAP_1_1_NS
    return _SOAP_1_2_NS


def _validate_ws_security(
    root: etree._Element,
    *,
    expected: WsSecurityUsernameToken | None,
    seen_nonces: OrderedDict[str, float],
    nonce_lock: threading.Lock,
    max_nonces: int = DEFAULT_MAX_WSSE_NONCES,
) -> tuple[bool, str | None]:
    """Validate OASIS WS-Security header UsernameToken (Digest/Text), Timestamp TTL, and nonce replay."""
    header_el = next(
        (child for child in root if _local_name(str(child.tag)) == "Header"),
        None,
    )
    if header_el is None:
        return False, "Missing required SOAP Header for WS-Security"
    sec = next((child for child in header_el if child.tag == f"{{{_WSSE_NS}}}Security"), None)
    if sec is None:
        return False, "Missing required WS-Security header"

    token_el = next((el for el in sec if el.tag == f"{{{_WSSE_NS}}}UsernameToken"), None)
    if token_el is None:
        return False, "WS-Security header missing UsernameToken element"

    username_el = next((el for el in token_el if el.tag == f"{{{_WSSE_NS}}}Username"), None)
    password_el = next((el for el in token_el if el.tag == f"{{{_WSSE_NS}}}Password"), None)
    username = (username_el.text or "").strip() if username_el is not None else ""
    password_val = (password_el.text or "").strip() if password_el is not None else ""
    if not username or not password_val:
        return False, "WS-Security UsernameToken requires non-empty Username and Password"

    now_utc = datetime.now(UTC)
    ts_el = next((el for el in sec if el.tag == f"{{{_WSU_NS}}}Timestamp"), None)
    if ts_el is not None:
        created_ts_el = next((el for el in ts_el if el.tag == f"{{{_WSU_NS}}}Created"), None)
        expires_ts_el = next((el for el in ts_el if el.tag == f"{{{_WSU_NS}}}Expires"), None)
        if expires_ts_el is None or not (expires_ts_el.text or "").strip():
            return False, "WS-Security wsu:Timestamp requires non-empty wsu:Expires"
        exp_res = _parse_soap_iso_utc(expires_ts_el.text or "", field_name="wsu:Expires")
        if exp_res.is_err:
            return False, exp_res.unwrap_err()
        expires_dt = exp_res.unwrap()
        if now_utc > expires_dt:
            return False, "WS-Security wsu:Timestamp has expired"
        if created_ts_el is not None and (created_ts_el.text or "").strip():
            cre_res = _parse_soap_iso_utc(created_ts_el.text or "", field_name="wsu:Created")
            if cre_res.is_err:
                return False, cre_res.unwrap_err()
            if cre_res.unwrap() > expires_dt:
                return False, "WS-Security wsu:Timestamp Created exceeds Expires"

    if expected is None:
        return True, None

    if not hmac.compare_digest(username, expected.username):
        return False, "Invalid WS-Security Username"

    pw_type = (password_el.attrib.get("Type") or "").strip() if password_el is not None else ""
    if (
        expected.password_mode is WsSecurityPasswordMode.PASSWORD_DIGEST
        or pw_type == _PASSWORD_DIGEST_TYPE
    ):
        nonce_el = next((el for el in token_el if el.tag == f"{{{_WSSE_NS}}}Nonce"), None)
        created_el = next((el for el in token_el if el.tag == f"{{{_WSU_NS}}}Created"), None)
        nonce_b64 = (nonce_el.text or "").strip() if nonce_el is not None else ""
        created_str = (created_el.text or "").strip() if created_el is not None else ""
        if not nonce_b64 or not created_str:
            return False, "WS-Security PasswordDigest requires Nonce and wsu:Created"
        tok_cre_res = _parse_soap_iso_utc(created_str, field_name="UsernameToken/wsu:Created")
        if tok_cre_res.is_err:
            return False, tok_cre_res.unwrap_err()
        if abs((now_utc - tok_cre_res.unwrap()).total_seconds()) > expected.ttl_seconds:
            return False, "WS-Security UsernameToken wsu:Created outside allowed TTL window"
        try:
            nonce_bytes = base64.b64decode(nonce_b64.encode("ascii"), validate=True)
        except (binascii.Error, ValueError):
            return False, "WS-Security Nonce is not valid base64"
        canonical_nonce = base64.b64encode(nonce_bytes).decode("ascii")
        expected_digest = base64.b64encode(
            hashlib.sha1(
                nonce_bytes + created_str.encode("utf-8") + expected.password.encode("utf-8")
            ).digest()
        ).decode("ascii")
        if not hmac.compare_digest(password_val, expected_digest):
            return False, "Invalid WS-Security PasswordDigest"
        now_mono = time.monotonic()
        with nonce_lock:
            expired_cutoff = now_mono - float(expected.ttl_seconds)
            while seen_nonces:
                oldest_key, oldest_ts = next(iter(seen_nonces.items()))
                if oldest_ts < expired_cutoff:
                    seen_nonces.pop(oldest_key)
                else:
                    break
            if canonical_nonce in seen_nonces:
                return False, "WS-Security Nonce replay detected"
            seen_nonces[canonical_nonce] = now_mono
            seen_nonces.move_to_end(canonical_nonce)
            while len(seen_nonces) > max_nonces:
                seen_nonces.popitem(last=False)
    elif not hmac.compare_digest(password_val, expected.password):
        return False, "Invalid WS-Security PasswordText"

    return True, None


def create_itron_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    require_ws_security: bool = False,
    expected_ws_security: WsSecurityUsernameToken | None = None,
    bronze_storage: ObjectStoragePort | None = None,
    bronze_prefix: str = "bronze/itron",
    max_request_bytes: int = DEFAULT_MAX_SOAP_REQUEST_BYTES,
    max_drop_intervals: int = 96,
) -> tuple[FastAPI, ItronSimulatorState]:
    """Build a hardened MultiSpeak SOAP 1.1/1.2 ASGI simulator matching ``ItronOpenWayHesConnector``."""
    clean_prefix = validate_bronze_prefix(bronze_prefix)
    if isinstance(max_request_bytes, bool) or max_request_bytes < 1:
        raise ValueError(f"max_request_bytes must be >= 1, got {max_request_bytes!r}")
    if isinstance(max_drop_intervals, bool) or max_drop_intervals < 1:
        raise ValueError(f"max_drop_intervals must be >= 1, got {max_drop_intervals!r}")

    state = ItronSimulatorState(
        chaos=ChaosEngine(chaos_policy),
        require_ws_security=require_ws_security or expected_ws_security is not None,
        expected_ws_security=expected_ws_security,
        max_request_bytes=max_request_bytes,
        max_drop_intervals=max_drop_intervals,
    )
    app = FastAPI(title="Integrena Itron MultiSpeak SOAP Simulator")
    attach_component_health_route(app, component_id="hes_itron", chaos=state.chaos)

    @app.post("/multispeak/mr")
    async def multispeak_soap(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        req_soap_ns = _detect_request_soap_ns(request.headers.get("content-type", ""))
        raw_bytes = await request.body()
        if len(raw_bytes) > state.max_request_bytes:
            return Response(
                content=_build_soap_fault_bytes(
                    soap_ns=req_soap_ns,
                    reason=f"SOAP request exceeds max_request_bytes ({state.max_request_bytes})",
                ),
                status_code=413,
                media_type=_soap_content_type(req_soap_ns),
            )

        parser = etree.XMLParser(
            resolve_entities=False,
            no_network=True,
            recover=False,
            load_dtd=False,
            dtd_validation=False,
            huge_tree=False,
        )
        try:
            root = etree.fromstring(raw_bytes, parser=parser)
        except etree.XMLSyntaxError as exc:
            return Response(
                content=_build_soap_fault_bytes(
                    soap_ns=req_soap_ns,
                    reason=f"Malformed SOAP XML: {exc}",
                ),
                status_code=400,
                media_type=_soap_content_type(req_soap_ns),
            )

        doc_tree = root.getroottree()
        if (
            doc_tree.docinfo.internalDTD is not None
            or doc_tree.docinfo.externalDTD is not None
            or doc_tree.docinfo.doctype
        ):
            return Response(
                content=_build_soap_fault_bytes(
                    soap_ns=req_soap_ns,
                    reason="Forbidden XML DOCTYPE / DTD declaration rejected",
                ),
                status_code=400,
                media_type=_soap_content_type(req_soap_ns),
            )

        if root.tag == f"{{{_SOAP_1_2_NS}}}Envelope":
            soap_ns = _SOAP_1_2_NS
        elif root.tag == f"{{{_SOAP_1_1_NS}}}Envelope":
            soap_ns = _SOAP_1_1_NS
        else:
            return Response(
                content=_build_soap_fault_bytes(
                    soap_ns=req_soap_ns,
                    reason="Root element must be a SOAP 1.1 or 1.2 Envelope",
                ),
                status_code=400,
                media_type=_soap_content_type(req_soap_ns),
            )

        decision = state.chaos.evaluate()
        if decision.mode in (FaultMode.RATE_LIMIT_429, FaultMode.UNAVAILABLE_503):
            headers = (
                {"Retry-After": str(decision.retry_after_seconds)}
                if decision.retry_after_seconds is not None
                else {}
            )
            return Response(
                content=decision.reason.encode("utf-8"),
                status_code=decision.http_status,
                media_type="text/plain",
                headers=headers,
            )
        if decision.mode is FaultMode.MALFORMED_BODY:
            return Response(
                content=b"<soap:Envelope><broken",
                status_code=200,
                media_type=_soap_content_type(soap_ns),
            )
        if decision.mode is FaultMode.VENDOR_ERROR:
            resp_el = etree.Element(f"{{{_MULTISPEAK_NS}}}MultiSpeakResponse")
            err_obj = etree.SubElement(resp_el, f"{{{_MULTISPEAK_NS}}}ErrorObject")
            err_str = etree.SubElement(err_obj, f"{{{_MULTISPEAK_NS}}}errorString")
            err_str.text = "Simulated MultiSpeak vendor rejection"
            return Response(
                content=_build_soap_envelope(soap_ns=soap_ns, body_child=resp_el),
                status_code=200,
                media_type=_soap_content_type(soap_ns),
            )

        wsse_ok, wsse_error = _validate_ws_security(
            root,
            expected=state.expected_ws_security,
            seen_nonces=state.seen_wsse_nonces,
            nonce_lock=state.wsse_nonce_lock,
            max_nonces=state.max_wsse_nonces,
        )
        if state.require_ws_security and not wsse_ok:
            return Response(
                content=_build_soap_fault_bytes(
                    soap_ns=soap_ns,
                    reason=wsse_error or "WS-Security authentication failed",
                ),
                status_code=401,
                media_type=_soap_content_type(soap_ns),
            )

        body_elem = next(
            (child for child in root if _local_name(str(child.tag)) == "Body"),
            None,
        )
        op_elem = body_elem[0] if body_elem is not None and len(body_elem) > 0 else None
        op_name = _local_name(str(op_elem.tag)) if op_elem is not None else "UnknownOperation"
        if not _XML_NCNAME_RE.fullmatch(op_name):
            return Response(
                content=_build_soap_fault_bytes(
                    soap_ns=soap_ns,
                    reason="Invalid MultiSpeak operation element name",
                ),
                status_code=400,
                media_type=_soap_content_type(soap_ns),
            )

        tx_id = ""
        slice_id = ""
        start_str = ""
        end_str = ""
        meter_ids: list[str] = []
        if op_elem is not None:
            for elem in op_elem.iter():
                lname = _local_name(str(elem.tag))
                text = (elem.text or "").strip()
                if lname == "transactionID" and text:
                    tx_id = text
                elif lname == "sliceID" and text:
                    slice_id = text
                elif lname == "startTime" and text:
                    start_str = text
                elif lname == "endTime" and text:
                    end_str = text
                elif lname == "meterID" and text:
                    meter_ids.append(text)

        # Validate sliceID and ISO timestamps strictly BEFORE reserving idempotency state
        if slice_id:
            seg_res = validate_safe_key_segment(slice_id, field_name="sliceID")
            if seg_res.is_err:
                return Response(
                    content=_build_soap_fault_bytes(
                        soap_ns=soap_ns,
                        reason=seg_res.unwrap_err(),
                    ),
                    status_code=400,
                    media_type=_soap_content_type(soap_ns),
                )
            slice_id = seg_res.unwrap()

        start_dt = datetime.now(UTC)
        end_dt = start_dt
        if start_str:
            start_res = _parse_soap_iso_utc(start_str, field_name="startTime")
            if start_res.is_err:
                return Response(
                    content=_build_soap_fault_bytes(
                        soap_ns=soap_ns,
                        reason=start_res.unwrap_err(),
                    ),
                    status_code=400,
                    media_type=_soap_content_type(soap_ns),
                )
            start_dt = start_res.unwrap()
        if end_str:
            end_res = _parse_soap_iso_utc(end_str, field_name="endTime")
            if end_res.is_err:
                return Response(
                    content=_build_soap_fault_bytes(
                        soap_ns=soap_ns,
                        reason=end_res.unwrap_err(),
                    ),
                    status_code=400,
                    media_type=_soap_content_type(soap_ns),
                )
            end_dt = end_res.unwrap()
            if start_str and end_dt <= start_dt:
                return Response(
                    content=_build_soap_fault_bytes(
                        soap_ns=soap_ns,
                        reason="endTime must be strictly greater than startTime",
                    ),
                    status_code=400,
                    media_type=_soap_content_type(soap_ns),
                )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="itr-tx",
        )
        ack_id = reservation.ack_id
        if not reservation.is_duplicate:
            try:
                dropped_uri: str | None = None
                if (
                    bronze_storage is not None
                    and op_name == "InitiateMeterReadByMeterIDs"
                    and meter_ids
                ):
                    interval_count = max(1, int((end_dt - start_dt).total_seconds() // 900))
                    xml_bytes = await asyncio.to_thread(
                        generate_multispeak_xml_bytes,
                        IntervalGenerationSpec(
                            meter_serials=tuple(meter_ids),
                            start_utc=start_dt,
                            intervals_per_meter=min(interval_count, state.max_drop_intervals),
                        ),
                    )
                    drop_key = f"{clean_prefix}/{slice_id or ack_id}.xml"
                    put_res = await bronze_storage.put_bytes(
                        drop_key,
                        xml_bytes,
                        content_type="application/xml",
                    )
                    if put_res.is_err:
                        err = put_res.unwrap_err()
                        await state.idempotency.release_on_failure(
                            idempotency_key=idempotency_key,
                            ack_id=ack_id,
                            generation=reservation.generation,
                        )
                        logger.error(
                            "itron_sim_bronze_drop_failed",
                            slice_id=slice_id,
                            error_code=err.code,
                            error_message=err.message,
                        )
                        return Response(
                            content=_build_soap_fault_bytes(
                                soap_ns=soap_ns,
                                reason=f"Bronze XML drop failed: {err.message}",
                            ),
                            status_code=503,
                            media_type=_soap_content_type(soap_ns),
                        )
                    dropped_uri = put_res.unwrap()

                state.operations.append(
                    ItronSoapOperationRecord(
                        ack_id=ack_id,
                        operation_name=op_name,
                        transaction_id=tx_id,
                        idempotency_key=idempotency_key,
                        had_ws_security=wsse_ok,
                        meter_ids=tuple(meter_ids),
                        dropped_bronze_uri=dropped_uri,
                    )
                )
                await state.idempotency.commit(
                    idempotency_key=idempotency_key,
                    ack_id=ack_id,
                    generation=reservation.generation,
                )
            except BaseException:
                await state.idempotency.release_on_failure(
                    idempotency_key=idempotency_key,
                    ack_id=ack_id,
                    generation=reservation.generation,
                )
                raise

        resp_el = etree.Element(f"{{{_MULTISPEAK_NS}}}{op_name}Response")
        tx_out = etree.SubElement(resp_el, f"{{{_MULTISPEAK_NS}}}transactionID")
        tx_out.text = ack_id
        code_out = etree.SubElement(resp_el, f"{{{_MULTISPEAK_NS}}}responseCode")
        code_out.text = "ACCEPTED"

        logger.info(
            "itron_sim_soap_accepted",
            operation=op_name,
            ack_id=ack_id,
            meter_count=len(meter_ids),
            had_ws_security=wsse_ok,
        )
        return Response(
            content=_build_soap_envelope(soap_ns=soap_ns, body_child=resp_el),
            status_code=200,
            media_type=_soap_content_type(soap_ns),
        )

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "vendor": HesVendor.ITRON.value,
                "operations": state.operations.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state
