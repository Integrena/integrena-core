"""FastAPI ASGI simulator for ZONOS HES DBRead extract & device command endpoints."""

from __future__ import annotations

from dataclasses import dataclass, field

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from canonical import HesVendor
from seedwork import Result
from simulators.common.chaos import ChaosEngine, ChaosPolicy
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_json_object,
)

logger = structlog.get_logger(__name__)


def _parse_optional_str(raw: object, *, field_name: str) -> Result[str, JSONResponse]:
    if raw is None:
        return Result.ok("")
    if not isinstance(raw, str):
        return Result.fail(
            JSONResponse(
                status_code=400,
                content={
                    "success": False,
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
                    "success": False,
                    "error": f"INVALID_{field_name.upper()}",
                    "message": f"Field '{field_name}' must be a list of non-empty strings.",
                },
            )
        )
    return Result.ok(tuple(item.strip() for item in raw))


@dataclass(frozen=True)
class ZonosExtractRecord:
    """Recorded DBRead extract request dispatched to the ZONOS simulator."""

    request_id: str
    idempotency_key: str
    slice_id: str
    meter_serials: tuple[str, ...]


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
    """Inspectable per-instance ZONOS simulator state."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    extract_requests: list[ZonosExtractRecord] = field(default_factory=list)
    command_requests: list[ZonosCommandRecord] = field(default_factory=list)

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts


def create_zonos_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
) -> tuple[FastAPI, ZonosSimulatorState]:
    """Build a standalone ZONOS FastAPI ASGI simulator matching ``ZonosHesConnector``."""
    state = ZonosSimulatorState(chaos=ChaosEngine(chaos_policy))
    app = FastAPI(title="Integrena ZONOS HES Simulator")

    @app.post("/api/dbread/profiles/extract")
    async def dispatch_extract(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label="ZONOS",
            extra_error_fields={"success": False},
        )
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()

        slice_res = _parse_optional_str(raw_body.get("sliceId"), field_name="sliceId")
        if slice_res.is_err:
            return slice_res.unwrap_err()
        meters_res = _parse_optional_str_list(
            raw_body.get("meterSerials"), field_name="meterSerials"
        )
        if meters_res.is_err:
            return meters_res.unwrap_err()
        meters = meters_res.unwrap()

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
            state.extract_requests.append(
                ZonosExtractRecord(
                    request_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    slice_id=slice_res.unwrap(),
                    meter_serials=meters,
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

        logger.info(
            "zonos_sim_extract_accepted",
            request_id=reservation.ack_id,
            meter_count=len(meters),
        )
        return JSONResponse(
            status_code=202, content={"requestId": reservation.ack_id, "success": True}
        )

    @app.post("/api/devices/commands")
    async def dispatch_command(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(
            state.chaos,
            vendor_label="ZONOS",
            extra_error_fields={"success": False},
        )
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
        cmd_type_res = _parse_optional_str(raw_body.get("commandType"), field_name="commandType")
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
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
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
                "extract_requests": len(state.extract_requests),
                "command_requests": len(state.command_requests),
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    return app, state
