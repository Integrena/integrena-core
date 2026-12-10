"""FastAPI ASGI simulator for Oracle MDM, SAP IS-U OData, and OMS with per-target isolation."""

from __future__ import annotations

import base64
import binascii
import hashlib
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from urllib.parse import quote, unquote, urlparse

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from ami.codecs import StorageCodec
from ami.ports.storage import ObjectStoragePort
from canonical import TargetSystem
from connectors.ports.outbound import ClaimCheckMode
from seedwork import JsonDict, Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
    parse_non_negative_int,
)

logger = structlog.get_logger(__name__)

_ODATA_KEY_RE = re.compile(r"\A\('((?:[^']|'')+)'\)\Z")
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_ALLOWED_CLAIM_URI_SCHEMES: frozenset[str] = frozenset(
    {"", "memory", "s3", "gs", "az", "abfs", "file"}
)
_SHA256_HEX_RE = re.compile(r"\A[0-9a-f]{64}\Z")


@dataclass(frozen=True)
class MdmBatchReceiptRecord:
    """Recorded Oracle MDM Silver batch receipt."""

    ack_id: str
    idempotency_key: str
    batch_id: str
    delivery_mode: str
    record_count: int
    payload_sha256: str
    claim_check_uri: str | None
    claim_check_verified: bool = False


@dataclass(frozen=True)
class SapEntityRecord:
    """Recorded SAP IS-U OData entity created or patched."""

    sap_entity_id: str
    entity_set: str
    idempotency_key: str
    method: str
    payload: JsonDict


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
class EnterpriseTargetState:
    """Isolated chaos & idempotency state for one external utility system (MDM, SAP, or OMS)."""

    target_system: TargetSystem
    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


@dataclass
class MdmSapOmsSimulatorState:
    """Inspectable per-instance state for Oracle MDM, SAP IS-U, and OMS with full target isolation."""

    mdm: EnterpriseTargetState = field(
        default_factory=lambda: EnterpriseTargetState(target_system=TargetSystem.ORACLE_MDM)
    )
    sap: EnterpriseTargetState = field(
        default_factory=lambda: EnterpriseTargetState(target_system=TargetSystem.SAP_ISU)
    )
    oms: EnterpriseTargetState = field(
        default_factory=lambda: EnterpriseTargetState(target_system=TargetSystem.OMS)
    )
    mdm_batches: list[MdmBatchReceiptRecord] = field(default_factory=list)
    sap_entities: dict[str, SapEntityRecord] = field(default_factory=dict)
    sap_requests_log: list[SapEntityRecord] = field(default_factory=list)
    oms_batches: list[OmsOutageBatchRecord] = field(default_factory=list)

    @property
    def total_oms_outages_received(self) -> int:
        return sum(batch.outage_count for batch in self.oms_batches)

    @property
    def duplicate_delivery_attempts(self) -> int:
        return (
            self.mdm.duplicate_delivery_attempts
            + self.sap.duplicate_delivery_attempts
            + self.oms.duplicate_delivery_attempts
        )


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


def _validate_claim_check_uri(uri: str) -> Result[str, JSONResponse]:
    cleaned = uri.strip()
    if not cleaned or "\x00" in cleaned or "\\" in cleaned:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "claimCheckUri contains forbidden characters.",
                },
            )
        )
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in _ALLOWED_CLAIM_URI_SCHEMES:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": f"Unsupported claimCheckUri scheme '{parsed.scheme}'.",
                },
            )
        )
    decoded_path = unquote(parsed.path)
    if "\x00" in decoded_path or "\\" in decoded_path:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Decoded claimCheckUri contains forbidden characters.",
                },
            )
        )
    if not parsed.scheme and decoded_path.startswith("/"):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Relative claimCheckUri must not start with '/'.",
                },
            )
        )
    segments = [seg for seg in decoded_path.split("/") if seg]
    if not segments or any(seg in (".", "..") for seg in segments):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "PATH_TRAVERSAL_BLOCKED",
                    "message": "claimCheckUri contains forbidden path traversal segments.",
                },
            )
        )
    return Result.ok(cleaned)


async def _verify_claim_check_object(
    *,
    storage: ObjectStoragePort,
    claim_check_uri: str,
    expected_sha256: str,
) -> Result[None, JSONResponse]:
    uri_res = _validate_claim_check_uri(claim_check_uri)
    if uri_res.is_err:
        return Result.fail(uri_res.unwrap_err())
    valid_uri = uri_res.unwrap()
    if not _SHA256_HEX_RE.fullmatch(expected_sha256):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_PAYLOAD_SHA256",
                    "message": "OBJECT_STORAGE_CLAIM_CHECK requires a valid 64-char hex payloadSha256.",
                },
            )
        )
    read_res = await storage.get_bytes(valid_uri)
    if read_res.is_err:
        err = read_res.unwrap_err()
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": f"Failed to read claimCheckUri '{claim_check_uri}': {err.message}",
                },
            )
        )
    codec = StorageCodec.detect_from_uri(urlparse(valid_uri).path)
    decomp_res = StorageCodec.decompress(read_res.unwrap(), codec)
    if decomp_res.is_err:
        err = decomp_res.unwrap_err()
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": f"Failed to decompress claimCheckUri '{claim_check_uri}': {err.message}",
                },
            )
        )
    actual_sha = hashlib.sha256(decomp_res.unwrap()).hexdigest()
    if actual_sha != expected_sha256:
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": "MDM_CLAIM_CHECK_VERIFICATION_FAILED",
                    "message": "Decompressed claim-check payload SHA-256 does not match payloadSha256.",
                    "expected": expected_sha256,
                    "actual": actual_sha,
                },
            )
        )
    return Result.ok(None)


def create_mdm_sap_oms_simulator_app(
    *,
    mdm_chaos_policy: ChaosPolicy | None = None,
    sap_chaos_policy: ChaosPolicy | None = None,
    oms_chaos_policy: ChaosPolicy | None = None,
    claim_storage: ObjectStoragePort | None = None,
) -> tuple[FastAPI, MdmSapOmsSimulatorState]:
    """Build a FastAPI ASGI simulator for Oracle MDM, SAP IS-U OData, and OMS with per-target isolation."""
    state = MdmSapOmsSimulatorState(
        mdm=EnterpriseTargetState(
            target_system=TargetSystem.ORACLE_MDM,
            chaos=ChaosEngine(mdm_chaos_policy),
        ),
        sap=EnterpriseTargetState(
            target_system=TargetSystem.SAP_ISU,
            chaos=ChaosEngine(sap_chaos_policy),
        ),
        oms=EnterpriseTargetState(
            target_system=TargetSystem.OMS,
            chaos=ChaosEngine(oms_chaos_policy),
        ),
    )
    app = FastAPI(title="Integrena Oracle MDM / SAP IS-U / OMS Simulator")

    @app.post("/mdm/v1/batches")
    async def receive_mdm_batch(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.mdm.chaos,
            vendor_label=TargetSystem.ORACLE_MDM.value.upper(),
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        count_res = parse_non_negative_int(
            body.get("recordCount"),
            field_name="recordCount",
            default=0,
        )
        if count_res.is_err:
            return count_res.unwrap_err()

        raw_mode = body.get("deliveryMode", ClaimCheckMode.INLINE.value)
        if not isinstance(raw_mode, str) or raw_mode not in (
            ClaimCheckMode.INLINE.value,
            ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value,
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_DELIVERY_MODE",
                    "message": f"Unsupported deliveryMode: {raw_mode!r}.",
                },
            )
        delivery_mode = raw_mode

        raw_batch_id = body.get("batchId")
        if raw_batch_id is not None and not isinstance(raw_batch_id, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_BATCH_ID",
                    "message": "Field 'batchId' must be a string.",
                },
            )
        batch_id = raw_batch_id.strip() if isinstance(raw_batch_id, str) else ""

        raw_sha = body.get("payloadSha256")
        if raw_sha is not None and not isinstance(raw_sha, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_PAYLOAD_SHA256",
                    "message": "Field 'payloadSha256' must be a string.",
                },
            )
        expected_sha = raw_sha.strip().lower() if isinstance(raw_sha, str) else ""

        claim_uri_raw = body.get("claimCheckUri")
        if claim_uri_raw is not None and not isinstance(claim_uri_raw, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLAIM_CHECK_URI",
                    "message": "Field 'claimCheckUri' must be a string.",
                },
            )
        claim_uri = (
            claim_uri_raw.strip()
            if isinstance(claim_uri_raw, str) and claim_uri_raw.strip()
            else None
        )
        claim_verified = False

        if delivery_mode == ClaimCheckMode.INLINE.value and "payloadText" in body:
            raw_text = body["payloadText"]
            if not isinstance(raw_text, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_PAYLOAD_TEXT",
                        "message": "Field 'payloadText' must be a string.",
                    },
                )
            raw_enc = body.get("payloadEncoding", "utf-8")
            encoding = raw_enc.strip().lower() if isinstance(raw_enc, str) else ""
            if encoding not in ("utf-8", "base64"):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_INLINE_PAYLOAD_ENCODING",
                        "message": f"Unsupported payloadEncoding: {raw_enc!r}.",
                    },
                )
            try:
                decoded_bytes = (
                    base64.b64decode(raw_text.encode("ascii"), validate=True)
                    if encoding == "base64"
                    else raw_text.encode("utf-8")
                )
            except (binascii.Error, UnicodeEncodeError, ValueError):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_INLINE_PAYLOAD_ENCODING",
                        "message": "Invalid base64 payloadText.",
                    },
                )
            actual_sha = hashlib.sha256(decoded_bytes).hexdigest()
            if expected_sha and actual_sha != expected_sha:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "MDM_SHA256_MISMATCH",
                        "expected": expected_sha,
                        "actual": actual_sha,
                    },
                )
        elif delivery_mode == ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value:
            if claim_uri is None:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "MDM_MISSING_CLAIM_CHECK_URI",
                        "message": "OBJECT_STORAGE_CLAIM_CHECK delivery requires a non-empty claimCheckUri.",
                    },
                )
            uri_check = _validate_claim_check_uri(claim_uri)
            if uri_check.is_err:
                return uri_check.unwrap_err()
            if claim_storage is not None:
                verify_res = await _verify_claim_check_object(
                    storage=claim_storage,
                    claim_check_uri=claim_uri,
                    expected_sha256=expected_sha,
                )
                if verify_res.is_err:
                    return verify_res.unwrap_err()
                claim_verified = True

        reservation = await state.mdm.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="mdm-ack",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={"ackId": reservation.ack_id, "duplicate": True},
            )

        try:
            record = MdmBatchReceiptRecord(
                ack_id=reservation.ack_id,
                idempotency_key=idempotency_key,
                batch_id=batch_id,
                delivery_mode=delivery_mode,
                record_count=count_res.unwrap(),
                payload_sha256=expected_sha,
                claim_check_uri=claim_uri,
                claim_check_verified=claim_verified,
            )
            state.mdm_batches.append(record)
            await state.mdm.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
        except BaseException:
            await state.mdm.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
            raise

        logger.info(
            "mdm_sim_batch_received",
            ack_id=reservation.ack_id,
            batch_id=record.batch_id,
            delivery_mode=delivery_mode,
            record_count=record.record_count,
            claim_check_verified=claim_verified,
        )
        return JSONResponse(
            status_code=202, content={"ackId": reservation.ack_id, "status": "ACCEPTED"}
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
        fault = evaluate_rest_chaos_response(
            state.sap.chaos,
            vendor_label=TargetSystem.SAP_ISU.value.upper(),
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        reservation = await state.sap.idempotency.reserve(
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
            state.sap_entities[f"{entity_set}:{reservation.ack_id}"] = rec
            state.sap_requests_log.append(rec)
            await state.sap.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
        except BaseException:
            await state.sap.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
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
        fault = evaluate_rest_chaos_response(
            state.sap.chaos,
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

        reservation = await state.sap.idempotency.reserve_existing_value(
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
            state.sap_entities[f"{entity_set}:{clean_key}"] = rec
            state.sap_requests_log.append(rec)
            await state.sap.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
        except BaseException:
            await state.sap.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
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

    @app.post("/oms/v1/outages")
    async def receive_oms_outages(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.oms.chaos,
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

        reservation = await state.oms.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="oms-ack",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={"ackId": reservation.ack_id, "duplicate": True},
            )

        try:
            state.oms_batches.append(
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
            await state.oms.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
        except BaseException:
            await state.oms.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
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
                "mdm": {
                    "batches": len(state.mdm_batches),
                    "duplicate_delivery_attempts": state.mdm.duplicate_delivery_attempts,
                    "chaos": state.mdm.chaos.snapshot_counts(),
                },
                "sap": {
                    "requests": len(state.sap_requests_log),
                    "duplicate_delivery_attempts": state.sap.duplicate_delivery_attempts,
                    "chaos": state.sap.chaos.snapshot_counts(),
                },
                "oms": {
                    "batches": len(state.oms_batches),
                    "outages_received": state.total_oms_outages_received,
                    "duplicate_delivery_attempts": state.oms.duplicate_delivery_attempts,
                    "chaos": state.oms.chaos.snapshot_counts(),
                },
            },
        )

    return app, state
