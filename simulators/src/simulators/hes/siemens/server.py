"""FastAPI ASGI simulator for Siemens EnergyIP REST extract & command endpoints."""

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
from simulators.common.payload_spec import IntervalGenerationSpec
from simulators.hes.siemens.generator import generate_energyip_ndjson_bytes
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class SiemensExtractRecord:
    """Recorded extract slice dispatched to the Siemens EnergyIP simulator."""

    request_id: str
    idempotency_key: str
    slice_id: str
    meter_identifiers: tuple[str, ...]
    dropped_bronze_uri: str | None = None


@dataclass(frozen=True)
class SiemensCommandRecord:
    """Recorded device command dispatched to the Siemens EnergyIP simulator."""

    request_id: str
    idempotency_key: str
    command_id: str
    meter_identifier: str
    operation: str


@dataclass
class SiemensSimulatorState:
    """Inspectable per-instance Siemens EnergyIP simulator state with O(1) bounded memory."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    extract_requests: BoundedRingBuffer[SiemensExtractRecord] = field(
        default_factory=BoundedRingBuffer
    )
    command_requests: BoundedRingBuffer[SiemensCommandRecord] = field(
        default_factory=BoundedRingBuffer
    )
    max_drop_intervals: int = 96

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def create_siemens_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    bronze_storage: ObjectStoragePort | None = None,
    bronze_prefix: str = "bronze/siemens",
    max_drop_intervals: int = 96,
) -> tuple[FastAPI, SiemensSimulatorState]:
    """Build a standalone Siemens EnergyIP ASGI simulator matching ``SiemensEnergyIpHesConnector``."""
    clean_prefix = validate_bronze_prefix(bronze_prefix)
    if isinstance(max_drop_intervals, bool) or max_drop_intervals < 1:
        raise ValueError(f"max_drop_intervals must be >= 1, got {max_drop_intervals!r}")
    state = SiemensSimulatorState(
        chaos=ChaosEngine(chaos_policy),
        max_drop_intervals=max_drop_intervals,
    )
    app = FastAPI(title="Integrena Siemens EnergyIP Simulator")
    attach_component_health_route(app, component_id="hes_siemens", chaos=state.chaos)

    @app.post("/energyip/v1/reads/extract")
    async def dispatch_extract(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="SIEMENS")
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        slice_res = parse_optional_str(raw_body.get("slice_id"), field_name="slice_id")
        if slice_res.is_err:
            return slice_res.unwrap_err()
        slice_id = slice_res.unwrap()
        if slice_id:
            seg_res = validate_safe_key_segment(slice_id, field_name="slice_id")
            if seg_res.is_err:
                return JSONResponse(
                    status_code=400,
                    content={"error": "INVALID_SLICE_ID", "message": seg_res.unwrap_err()},
                )
            slice_id = seg_res.unwrap()

        meters_res = parse_optional_str_list(
            raw_body.get("meter_identifiers"), field_name="meter_identifiers"
        )
        if meters_res.is_err:
            return meters_res.unwrap_err()
        meters = meters_res.unwrap()

        now_utc = datetime.now(UTC)
        default_start = now_utc - timedelta(hours=1)
        start_res = parse_iso_utc(
            raw_body.get("interval_start"),
            field_name="interval_start",
            default=default_start,
        )
        if start_res.is_err:
            return start_res.unwrap_err()
        end_res = parse_iso_utc(
            raw_body.get("interval_end"),
            field_name="interval_end",
            default=now_utc,
        )
        if end_res.is_err:
            return end_res.unwrap_err()
        start_dt = start_res.unwrap()
        end_dt = end_res.unwrap()
        if (
            raw_body.get("interval_start") is not None
            and raw_body.get("interval_end") is not None
            and end_dt <= start_dt
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_TIME_RANGE",
                    "message": "interval_end must be strictly greater than interval_start.",
                },
            )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="sie-ext",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=202,
                content={"requestId": reservation.ack_id, "duplicate": True},
            )

        try:
            dropped_uri: str | None = None
            if bronze_storage is not None and meters:
                interval_count = max(1, int((end_dt - start_dt).total_seconds() // 900))
                gen_spec = IntervalGenerationSpec(
                    meter_serials=meters,
                    start_utc=start_dt,
                    intervals_per_meter=min(interval_count, state.max_drop_intervals),
                )
                ndjson_bytes = await asyncio.to_thread(generate_energyip_ndjson_bytes, gen_spec)
                safe_name = slice_id or reservation.ack_id
                put_res = await bronze_storage.put_bytes(
                    f"{clean_prefix}/{safe_name}.ndjson",
                    ndjson_bytes,
                    content_type="application/x-ndjson",
                )
                if put_res.is_err:
                    err = put_res.unwrap_err()
                    await state.idempotency.release_on_failure(
                        idempotency_key=idempotency_key,
                        ack_id=reservation.ack_id,
                        generation=reservation.generation,
                    )
                    logger.error(
                        "siemens_sim_bronze_drop_failed",
                        slice_id=safe_name,
                        error_code=err.code,
                    )
                    return JSONResponse(
                        status_code=503,
                        content={"error": "BRONZE_DROP_FAILED", "message": err.message},
                    )
                dropped_uri = put_res.unwrap()

            state.extract_requests.append(
                SiemensExtractRecord(
                    request_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    slice_id=slice_id,
                    meter_identifiers=meters,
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
            "siemens_sim_extract_accepted",
            request_id=reservation.ack_id,
            meter_count=len(meters),
            dropped_bronze_uri=dropped_uri,
        )
        return JSONResponse(
            status_code=202,
            content={
                "requestId": reservation.ack_id,
                "status": "ACCEPTED",
                "bronzeUri": dropped_uri,
            },
        )

    @app.post("/energyip/v1/commands")
    async def dispatch_command(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="SIEMENS")
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        cmd_id_res = parse_optional_str(raw_body.get("command_id"), field_name="command_id")
        if cmd_id_res.is_err:
            return cmd_id_res.unwrap_err()
        meter_res = parse_optional_str(
            raw_body.get("meter_identifier"), field_name="meter_identifier"
        )
        if meter_res.is_err:
            return meter_res.unwrap_err()
        op_res = parse_optional_str(raw_body.get("operation"), field_name="operation")
        if op_res.is_err:
            return op_res.unwrap_err()

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="sie-cmd",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=202,
                content={"requestId": reservation.ack_id, "duplicate": True},
            )

        try:
            state.command_requests.append(
                SiemensCommandRecord(
                    request_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    command_id=cmd_id_res.unwrap(),
                    meter_identifier=meter_res.unwrap(),
                    operation=op_res.unwrap(),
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
            status_code=202, content={"requestId": reservation.ack_id, "status": "QUEUED"}
        )

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "vendor": HesVendor.SIEMENS.value,
                "extract_requests": state.extract_requests.total_count,
                "command_requests": state.command_requests.total_count,
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state
