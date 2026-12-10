"""FastAPI ASGI simulator for Landis+Gyr Gridstream REST extract & device command endpoints."""

from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass, field
from datetime import UTC, datetime

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from ami.ports.storage import ObjectStoragePort
from canonical import HesVendor
from seedwork import Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
    validate_bronze_prefix,
    validate_safe_key_segment,
)
from simulators.common.payload_spec import IntervalGenerationSpec
from simulators.landis_sim.generator import generate_cmep_csv_bytes

logger = structlog.get_logger(__name__)


def _parse_optional_str(
    raw: object, *, field_name: str, default: str = ""
) -> Result[str, JSONResponse]:
    if raw is None:
        return Result.ok(default)
    if not isinstance(raw, str):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": f"INVALID_{field_name.upper()}",
                    "message": f"Field '{field_name}' must be a string.",
                },
            )
        )
    return Result.ok(raw.strip())


def _parse_optional_str_list(
    raw: object, *, field_name: str
) -> Result[tuple[str, ...], JSONResponse]:
    if raw is None:
        return Result.ok(())
    if not isinstance(raw, list) or any(
        not isinstance(item, str) or not item.strip() for item in raw
    ):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "error": f"INVALID_{field_name.upper()}",
                    "message": f"Field '{field_name}' must be a list of non-empty strings.",
                },
            )
        )
    return Result.ok(tuple(item.strip() for item in raw))


@dataclass(frozen=True)
class LandisExtractDispatchRecord:
    """Recorded interval extract slice dispatched to the Landis+Gyr simulator."""

    request_id: str
    idempotency_key: str
    slice_id: str
    correlation_id: str
    meter_serials: tuple[str, ...]
    start_time_utc: datetime
    end_time_utc: datetime
    dropped_bronze_uri: str | None = None


@dataclass(frozen=True)
class LandisCommandRecord:
    """Recorded device control command dispatched to the Landis+Gyr simulator."""

    request_id: str
    idempotency_key: str
    command_id: str
    meter_serial: str
    action: str


@dataclass
class LandisSimulatorState:
    """Inspectable, per-instance simulator state (zero global mutable singletons)."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    extract_requests: list[LandisExtractDispatchRecord] = field(default_factory=list)
    command_requests: list[LandisCommandRecord] = field(default_factory=list)
    sftp_drop_delay_seconds: float = 0.0
    max_drop_intervals: int = 96

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def create_landis_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    bronze_storage: ObjectStoragePort | None = None,
    bronze_prefix: str = "bronze/landis_gyr",
    sftp_drop_delay_seconds: float = 0.0,
    max_drop_intervals: int = 96,
) -> tuple[FastAPI, LandisSimulatorState]:
    """Build a standalone Landis+Gyr Gridstream FastAPI ASGI simulator and its inspectable state."""
    clean_prefix = validate_bronze_prefix(bronze_prefix)
    if isinstance(max_drop_intervals, bool) or max_drop_intervals < 1:
        raise ValueError(f"max_drop_intervals must be >= 1, got {max_drop_intervals!r}")
    if (
        isinstance(sftp_drop_delay_seconds, bool)
        or not math.isfinite(sftp_drop_delay_seconds)
        or sftp_drop_delay_seconds < 0.0
    ):
        raise ValueError(
            f"sftp_drop_delay_seconds must be finite and >= 0.0, got {sftp_drop_delay_seconds!r}"
        )

    state = LandisSimulatorState(
        chaos=ChaosEngine(chaos_policy),
        sftp_drop_delay_seconds=sftp_drop_delay_seconds,
        max_drop_intervals=max_drop_intervals,
    )
    app = FastAPI(title="Integrena Landis+Gyr Gridstream Simulator")

    @app.post("/api/v1/intervals/extract")
    async def dispatch_extract(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="LANDIS")
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        now_utc = datetime.now(UTC)
        start_res = parse_iso_utc(
            raw_body.get("startTimeUtc"), field_name="startTimeUtc", default=now_utc
        )
        if start_res.is_err:
            return start_res.unwrap_err()
        end_res = parse_iso_utc(
            raw_body.get("endTimeUtc"), field_name="endTimeUtc", default=now_utc
        )
        if end_res.is_err:
            return end_res.unwrap_err()
        start_dt = start_res.unwrap()
        end_dt = end_res.unwrap()
        if (
            raw_body.get("startTimeUtc") is not None
            and raw_body.get("endTimeUtc") is not None
            and end_dt <= start_dt
        ):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_TIME_RANGE",
                    "message": "endTimeUtc must be strictly greater than startTimeUtc.",
                },
            )

        raw_slice_id = raw_body.get("sliceId")
        if raw_slice_id is None:
            slice_id = "unknown"
        elif not isinstance(raw_slice_id, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_SLICE_ID",
                    "message": "Field 'sliceId' must be a string.",
                },
            )
        else:
            seg_res = validate_safe_key_segment(raw_slice_id, field_name="sliceId")
            if seg_res.is_err:
                return JSONResponse(
                    status_code=400,
                    content={"error": "INVALID_SLICE_ID", "message": seg_res.unwrap_err()},
                )
            slice_id = seg_res.unwrap()

        corr_res = _parse_optional_str(raw_body.get("correlationId"), field_name="correlationId")
        if corr_res.is_err:
            return corr_res.unwrap_err()
        correlation_id = corr_res.unwrap()

        meters_res = _parse_optional_str_list(raw_body.get("meters"), field_name="meters")
        if meters_res.is_err:
            return meters_res.unwrap_err()
        meters = meters_res.unwrap()

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="lg-ext",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=202,
                content={"requestId": reservation.ack_id, "status": "ACCEPTED", "duplicate": True},
            )

        try:
            dropped_uri: str | None = None
            if bronze_storage is not None and meters:
                if state.sftp_drop_delay_seconds > 0.0:
                    await asyncio.sleep(state.sftp_drop_delay_seconds)
                interval_count = max(1, int((end_dt - start_dt).total_seconds() // 900))
                gen_spec = IntervalGenerationSpec(
                    meter_serials=meters,
                    start_utc=start_dt,
                    intervals_per_meter=min(interval_count, state.max_drop_intervals),
                )
                csv_bytes = await asyncio.to_thread(generate_cmep_csv_bytes, gen_spec)
                drop_key = f"{clean_prefix}/{slice_id}.csv"
                put_res = await bronze_storage.put_bytes(
                    drop_key,
                    csv_bytes,
                    content_type="text/csv",
                )
                if put_res.is_err:
                    err = put_res.unwrap_err()
                    await state.idempotency.release_on_failure(
                        idempotency_key=idempotency_key,
                        ack_id=reservation.ack_id,
                    )
                    logger.error(
                        "landis_sim_bronze_drop_failed",
                        slice_id=slice_id,
                        error_code=err.code,
                        error_message=err.message,
                    )
                    return JSONResponse(
                        status_code=503,
                        content={"error": "BRONZE_DROP_FAILED", "message": err.message},
                    )
                dropped_uri = put_res.unwrap()

            record = LandisExtractDispatchRecord(
                request_id=reservation.ack_id,
                idempotency_key=idempotency_key,
                slice_id=slice_id,
                correlation_id=correlation_id,
                meter_serials=meters,
                start_time_utc=start_dt,
                end_time_utc=end_dt,
                dropped_bronze_uri=dropped_uri,
            )
            state.extract_requests.append(record)
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
            raise

        logger.info(
            "landis_sim_extract_accepted",
            request_id=reservation.ack_id,
            slice_id=slice_id,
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

    @app.post("/api/v1/devices/commands")
    async def dispatch_command(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="LANDIS")
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        cmd_id_res = _parse_optional_str(raw_body.get("commandId"), field_name="commandId")
        if cmd_id_res.is_err:
            return cmd_id_res.unwrap_err()
        meter_res = _parse_optional_str(raw_body.get("meterSerial"), field_name="meterSerial")
        if meter_res.is_err:
            return meter_res.unwrap_err()
        action_res = _parse_optional_str(raw_body.get("action"), field_name="action")
        if action_res.is_err:
            return action_res.unwrap_err()

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix="lg-cmd",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=202,
                content={"requestId": reservation.ack_id, "duplicate": True},
            )

        try:
            state.command_requests.append(
                LandisCommandRecord(
                    request_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    command_id=cmd_id_res.unwrap(),
                    meter_serial=meter_res.unwrap(),
                    action=action_res.unwrap(),
                )
            )
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
            )
            raise

        return JSONResponse(
            status_code=202,
            content={"requestId": reservation.ack_id, "status": "QUEUED"},
        )

    @app.get("/sim/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "vendor": HesVendor.LANDIS_GYR.value,
                "extract_requests": len(state.extract_requests),
                "command_requests": len(state.command_requests),
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state
