"""FastAPI ASGI simulator for ZONOS HES DBRead extract & device command endpoints."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import HesVendor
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
    parse_optional_str,
    parse_optional_str_list,
    validate_bronze_prefix,
    validate_safe_key_segment,
)
from simulators.hes.zonos.generator import ZonosBillingProfileSpec, generate_zonos_profile_bytes
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)

_ZONOS_ERR_EXTRA: dict[str, object] = {"success": False}


@dataclass(frozen=True)
class ZonosExtractRecord:
    """Recorded DBRead extract request dispatched to the ZONOS simulator."""

    request_id: str
    idempotency_key: str
    slice_id: str
    meter_serials: tuple[str, ...]
    dropped_bronze_uri: str | None = None


@dataclass(frozen=True)
class ZonosCommandRecord:
    """Recorded device command dispatched to the ZONOS simulator."""

    request_id: str
    idempotency_key: str
    command_id: str
    meter_serial: str
    command_type: str


@dataclass
class ZonosSimulatorState:
    """Inspectable per-instance ZONOS simulator state with O(1) bounded memory."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    extract_requests: BoundedRingBuffer[ZonosExtractRecord] = field(
        default_factory=BoundedRingBuffer
    )
    command_requests: BoundedRingBuffer[ZonosCommandRecord] = field(
        default_factory=BoundedRingBuffer
    )

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def create_zonos_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    bronze_storage: ObjectStoragePort | None = None,
    bronze_prefix: str = "bronze/zonos",
) -> tuple[FastAPI, ZonosSimulatorState]:
    """Build a standalone ZONOS FastAPI ASGI simulator matching ``ZonosHesConnector``."""
    clean_prefix = validate_bronze_prefix(bronze_prefix)
    state = ZonosSimulatorState(chaos=ChaosEngine(chaos_policy))
    app = FastAPI(title="Integrena ZONOS HES Simulator")
    attach_component_health_route(app, component_id="hes_zonos", chaos=state.chaos)

    @app.post("/api/dbread/profiles/extract")
    async def dispatch_extract(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label="ZONOS",
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        slice_res = parse_optional_str(
            raw_body.get("sliceId"),
            field_name="sliceId",
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if slice_res.is_err:
            return slice_res.unwrap_err()
        slice_id = slice_res.unwrap()
        if slice_id:
            seg_res = validate_safe_key_segment(slice_id, field_name="sliceId")
            if seg_res.is_err:
                return JSONResponse(
                    status_code=400,
                    content={
                        "success": False,
                        "error": "INVALID_SLICE_ID",
                        "message": seg_res.unwrap_err(),
                    },
                )
            slice_id = seg_res.unwrap()

        meters_res = parse_optional_str_list(
            raw_body.get("meterSerials"),
            field_name="meterSerials",
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if meters_res.is_err:
            return meters_res.unwrap_err()
        meters = meters_res.unwrap()

        now_utc = datetime.now(UTC)
        default_from = now_utc - timedelta(hours=1)
        from_res = parse_iso_utc(
            raw_body.get("fromUtc"),
            field_name="fromUtc",
            default=default_from,
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if from_res.is_err:
            return from_res.unwrap_err()
        to_res = parse_iso_utc(
            raw_body.get("toUtc"),
            field_name="toUtc",
            default=now_utc,
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if to_res.is_err:
            return to_res.unwrap_err()
        from_dt = from_res.unwrap()
        to_dt = to_res.unwrap()
        if (
            raw_body.get("fromUtc") is not None
            and raw_body.get("toUtc") is not None
            and to_dt <= from_dt
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "success": False,
                    "error": "INVALID_TIME_RANGE",
                    "message": "toUtc must be strictly greater than fromUtc.",
                },
            )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="zon-ext",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=202,
                content={"requestId": reservation.ack_id, "success": True, "duplicate": True},
            )

        try:
            dropped_uri: str | None = None
            if bronze_storage is not None and meters:
                gen_spec = ZonosBillingProfileSpec(
                    meter_serials=meters,
                    captured_at_utc=to_dt,
                    max_demand_measured_at_utc=from_dt,
                    tou_tier_count=4,
                )
                json_bytes = await asyncio.to_thread(generate_zonos_profile_bytes, gen_spec)
                safe_name = slice_id or reservation.ack_id
                put_res = await bronze_storage.put_bytes(
                    f"{clean_prefix}/{safe_name}.json",
                    json_bytes,
                    content_type="application/json",
                )
                if put_res.is_err:
                    err = put_res.unwrap_err()
                    await state.idempotency.release_on_failure(
                        idempotency_key=idempotency_key,
                        ack_id=reservation.ack_id,
                        generation=reservation.generation,
                    )
                    logger.error(
                        "zonos_sim_bronze_drop_failed",
                        slice_id=safe_name,
                        error_code=err.code,
                    )
                    return JSONResponse(
                        status_code=503,
                        content={
                            "success": False,
                            "error": "BRONZE_DROP_FAILED",
                            "message": err.message,
                        },
                    )
                dropped_uri = put_res.unwrap()

            state.extract_requests.append(
                ZonosExtractRecord(
                    request_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    slice_id=slice_id,
                    meter_serials=meters,
                    dropped_bronze_uri=dropped_uri,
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

        logger.info(
            "zonos_sim_extract_accepted",
            request_id=reservation.ack_id,
            meter_count=len(meters),
            dropped_bronze_uri=dropped_uri,
        )
        return JSONResponse(
            status_code=202,
            content={
                "requestId": reservation.ack_id,
                "success": True,
                "bronzeUri": dropped_uri,
            },
        )

    @app.post("/api/devices/commands")
    async def dispatch_command(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label="ZONOS",
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        cmd_id_res = parse_optional_str(
            raw_body.get("commandId"),
            field_name="commandId",
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if cmd_id_res.is_err:
            return cmd_id_res.unwrap_err()
        meter_res = parse_optional_str(
            raw_body.get("meterSerial"),
            field_name="meterSerial",
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if meter_res.is_err:
            return meter_res.unwrap_err()
        cmd_type_res = parse_optional_str(
            raw_body.get("commandType"),
            field_name="commandType",
            extra_error_fields=_ZONOS_ERR_EXTRA,
        )
        if cmd_type_res.is_err:
            return cmd_type_res.unwrap_err()

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="zon-cmd",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=202,
                content={"requestId": reservation.ack_id, "success": True, "duplicate": True},
            )

        try:
            state.command_requests.append(
                ZonosCommandRecord(
                    request_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    command_id=cmd_id_res.unwrap(),
                    meter_serial=meter_res.unwrap(),
                    command_type=cmd_type_res.unwrap(),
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
            status_code=202, content={"requestId": reservation.ack_id, "success": True}
        )

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "vendor": HesVendor.ZONOS.value,
                "extract_requests": state.extract_requests.total_count,
                "command_requests": state.command_requests.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state
