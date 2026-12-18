"""Shared HES remote device command & cancel routes for UC-02 simulator endpoints."""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum

import structlog
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import (
    HesDispatchMode,
    HesVendor,
)
from seedwork import JsonDict
from simulators.common.chaos import ChaosEngine
from simulators.common.discovery_routes import BoundedRingBuffer
from simulators.common.http_helpers import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_json_object,
    parse_optional_str,
)

logger = structlog.get_logger(__name__)


class HesCommandBehavior(StrEnum):
    """Simulated HES execution outcome mode for remote device commands."""

    SYNC_TERMINAL = "SYNC_TERMINAL"
    ASYNC_ACCEPTED = "ASYNC_ACCEPTED"
    RELAY_FAULT = "RELAY_FAULT"
    NO_RELAY = "NO_RELAY"
    TIMEOUT = "TIMEOUT"


@dataclass(frozen=True)
class HesDispatchedCommandRecord:
    """Recorded UC-02 device command received by a HES simulator."""

    hes_command_id: str
    command_id: str
    external_command_id: str
    batch_id: str
    meter_serial: str
    hes_device_id: str
    command_type: str
    behavior: HesCommandBehavior
    dispatch_mode: HesDispatchMode
    idempotency_key: str
    correlation_id: str
    received_at_utc: datetime


@dataclass(frozen=True)
class HesCancelledCommandRecord:
    """Recorded UC-02 best-effort cancel request received by a HES simulator."""

    cancel_ack_id: str
    hes_command_id: str
    command_id: str
    batch_id: str
    meter_serial: str
    reason: str
    idempotency_key: str
    correlation_id: str
    cancelled_at_utc: datetime


_MAX_METER_BEHAVIOR_OVERRIDES = 10_000


@dataclass
class HesDeviceCommandState:
    """Inspectable per-HES state for UC-02 remote disconnect commands & cancellations."""

    hes_vendor: HesVendor
    default_behavior: HesCommandBehavior = HesCommandBehavior.ASYNC_ACCEPTED
    meter_behaviors: OrderedDict[str, HesCommandBehavior] = field(default_factory=OrderedDict)
    dispatched_commands: BoundedRingBuffer[HesDispatchedCommandRecord] = field(
        default_factory=BoundedRingBuffer
    )
    cancelled_commands: BoundedRingBuffer[HesCancelledCommandRecord] = field(
        default_factory=BoundedRingBuffer
    )
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    def resolve_behavior(self, meter_serial: str) -> HesCommandBehavior:
        with self._lock:
            return self.meter_behaviors.get(meter_serial.strip(), self.default_behavior)

    def get_default_behavior(self) -> HesCommandBehavior:
        with self._lock:
            return self.default_behavior

    def set_default_behavior(self, behavior: HesCommandBehavior) -> None:
        with self._lock:
            self.default_behavior = behavior

    def set_meter_behavior(self, meter_serial: str, behavior: HesCommandBehavior) -> None:
        cleaned = meter_serial.strip()
        if cleaned:
            with self._lock:
                self.meter_behaviors[cleaned] = behavior
                self.meter_behaviors.move_to_end(cleaned)
                while len(self.meter_behaviors) > _MAX_METER_BEHAVIOR_OVERRIDES:
                    self.meter_behaviors.popitem(last=False)

    def snapshot_meter_behaviors(self) -> dict[str, str]:
        with self._lock:
            return {k: v.value for k, v in self.meter_behaviors.items()}

    def clear_overrides(self) -> None:
        with self._lock:
            self.meter_behaviors.clear()

    def reset(self, *, default_behavior: HesCommandBehavior) -> None:
        with self._lock:
            self.default_behavior = default_behavior
            self.meter_behaviors.clear()
        self.dispatched_commands.clear()
        self.cancelled_commands.clear()

    def build_async_callback_payload(
        self,
        *,
        hes_command_id: str,
        status: str = "SUCCEEDED",
        reason_code: str | None = None,
        detail: str | None = None,
    ) -> JsonDict | None:
        """Build a canonical HES async callback payload for a previously accepted command."""
        record = next(
            (r for r in self.dispatched_commands.snapshot() if r.hes_command_id == hes_command_id),
            None,
        )
        if record is None:
            return None
        norm_status = status.strip().upper()
        default_reason = "HES_DISCONNECTED" if norm_status == "SUCCEEDED" else "FAILED_RELAY_FAULT"
        return {
            "event_type": "hes.command.completed",
            "hes_vendor": self.hes_vendor.value,
            "hes_command_id": record.hes_command_id,
            "command_id": record.command_id,
            "batch_id": record.batch_id,
            "meter_serial": record.meter_serial,
            "status": norm_status,
            "reason_code": reason_code or default_reason,
            "detail": detail
            or f"Simulated {self.hes_vendor.value} async callback ({norm_status}).",
            "completed_at_utc": datetime.now(UTC).isoformat(),
            "correlation_id": record.correlation_id,
        }


def default_command_behavior_for_vendor(hes_vendor: HesVendor) -> HesCommandBehavior:
    """Return realistic default command dispatch mode per HES vendor."""
    if hes_vendor is HesVendor.ITRON:
        return HesCommandBehavior.SYNC_TERMINAL
    return HesCommandBehavior.ASYNC_ACCEPTED


def attach_hes_device_command_routes(
    app: FastAPI,
    *,
    hes_vendor: HesVendor,
    chaos: ChaosEngine,
    idempotency: IdempotencyTracker,
    command_state: HesDeviceCommandState | None = None,
) -> HesDeviceCommandState:
    """Attach canonical UC-02 `/commands` and `/commands/{id}/cancel` endpoints to a HES app."""
    state = command_state or HesDeviceCommandState(
        hes_vendor=hes_vendor,
        default_behavior=default_command_behavior_for_vendor(hes_vendor),
    )
    vendor_label = f"HES_{hes_vendor.value.upper()}"
    prefix = f"{hes_vendor.value[:3]}-cmd"

    @app.post("/commands")
    async def dispatch_device_command(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(chaos, vendor_label=vendor_label)
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        cmd_id_res = parse_optional_str(body.get("command_id"), field_name="command_id")
        if cmd_id_res.is_err:
            return cmd_id_res.unwrap_err()
        ext_id_res = parse_optional_str(
            body.get("external_command_id"), field_name="external_command_id"
        )
        if ext_id_res.is_err:
            return ext_id_res.unwrap_err()
        batch_id_res = parse_optional_str(body.get("batch_id"), field_name="batch_id")
        if batch_id_res.is_err:
            return batch_id_res.unwrap_err()
        meter_res = parse_optional_str(body.get("meter_serial"), field_name="meter_serial")
        if meter_res.is_err:
            return meter_res.unwrap_err()
        dev_res = parse_optional_str(body.get("hes_device_id"), field_name="hes_device_id")
        if dev_res.is_err:
            return dev_res.unwrap_err()
        type_res = parse_optional_str(body.get("command_type"), field_name="command_type")
        if type_res.is_err:
            return type_res.unwrap_err()
        corr_res = parse_optional_str(body.get("correlation_id"), field_name="correlation_id")
        if corr_res.is_err:
            return corr_res.unwrap_err()

        meter_serial = meter_res.unwrap()
        if not meter_serial:
            return JSONResponse(
                status_code=400,
                content={
                    "error": "MISSING_METER_SERIAL",
                    "message": "Field 'meter_serial' is required.",
                },
            )

        behavior = state.resolve_behavior(meter_serial)
        is_sync = behavior in (
            HesCommandBehavior.SYNC_TERMINAL,
            HesCommandBehavior.RELAY_FAULT,
            HesCommandBehavior.NO_RELAY,
        )
        dispatch_mode = HesDispatchMode.SYNC_TERMINAL if is_sync else HesDispatchMode.ASYNC_ACCEPTED

        reservation = await idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix=prefix,
        )
        hes_cmd_id = reservation.ack_id
        if reservation.is_duplicate:
            return _build_command_response(
                hes_command_id=hes_cmd_id,
                behavior=behavior,
                dispatch_mode=dispatch_mode,
                hes_vendor=hes_vendor,
                duplicate=True,
            )

        try:
            state.dispatched_commands.append(
                HesDispatchedCommandRecord(
                    hes_command_id=hes_cmd_id,
                    command_id=cmd_id_res.unwrap(),
                    external_command_id=ext_id_res.unwrap(),
                    batch_id=batch_id_res.unwrap(),
                    meter_serial=meter_serial,
                    hes_device_id=dev_res.unwrap(),
                    command_type=type_res.unwrap() or "REMOTE_DISCONNECT",
                    behavior=behavior,
                    dispatch_mode=dispatch_mode,
                    idempotency_key=idempotency_key,
                    correlation_id=corr_res.unwrap(),
                    received_at_utc=datetime.now(UTC),
                )
            )
            await idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=hes_cmd_id,
                generation=reservation.generation,
            )
        except BaseException:
            await idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=hes_cmd_id,
                generation=reservation.generation,
            )
            raise

        logger.info(
            "hes_sim_device_command_received",
            hes_vendor=hes_vendor.value,
            hes_command_id=hes_cmd_id,
            meter_serial=meter_serial,
            behavior=behavior.value,
        )
        return _build_command_response(
            hes_command_id=hes_cmd_id,
            behavior=behavior,
            dispatch_mode=dispatch_mode,
            hes_vendor=hes_vendor,
            duplicate=False,
        )

    @app.post("/commands/{hes_command_id}/cancel")
    async def cancel_device_command(
        hes_command_id: str,
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(chaos, vendor_label=vendor_label)
        if fault is not None:
            return fault

        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        cmd_id_res = parse_optional_str(body.get("command_id"), field_name="command_id")
        if cmd_id_res.is_err:
            return cmd_id_res.unwrap_err()
        batch_id_res = parse_optional_str(body.get("batch_id"), field_name="batch_id")
        if batch_id_res.is_err:
            return batch_id_res.unwrap_err()
        meter_res = parse_optional_str(body.get("meter_serial"), field_name="meter_serial")
        if meter_res.is_err:
            return meter_res.unwrap_err()
        reason_res = parse_optional_str(body.get("reason"), field_name="reason")
        if reason_res.is_err:
            return reason_res.unwrap_err()
        corr_res = parse_optional_str(body.get("correlation_id"), field_name="correlation_id")
        if corr_res.is_err:
            return corr_res.unwrap_err()

        reservation = await idempotency.reserve(
            idempotency_key=idempotency_key,
            prefix=f"{prefix}-cxl",
        )
        if reservation.is_duplicate:
            return JSONResponse(
                status_code=200,
                content={
                    "ackId": reservation.ack_id,
                    "hes_command_id": hes_command_id,
                    "cancelled": True,
                    "status": "CANCELLED",
                    "duplicate": True,
                },
            )

        try:
            state.cancelled_commands.append(
                HesCancelledCommandRecord(
                    cancel_ack_id=reservation.ack_id,
                    hes_command_id=hes_command_id,
                    command_id=cmd_id_res.unwrap(),
                    batch_id=batch_id_res.unwrap(),
                    meter_serial=meter_res.unwrap(),
                    reason=reason_res.unwrap() or "TTL_EXPIRED",
                    idempotency_key=idempotency_key,
                    correlation_id=corr_res.unwrap(),
                    cancelled_at_utc=datetime.now(UTC),
                )
            )
            await idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        logger.info(
            "hes_sim_device_command_cancelled",
            hes_vendor=hes_vendor.value,
            hes_command_id=hes_command_id,
            reason=reason_res.unwrap() or "TTL_EXPIRED",
        )
        return JSONResponse(
            status_code=200,
            content={
                "ackId": reservation.ack_id,
                "hes_command_id": hes_command_id,
                "cancelled": True,
                "status": "CANCELLED",
            },
        )

    @app.post("/sim/command-config")
    async def configure_command_behavior(request: Request) -> Response:
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        next_default: HesCommandBehavior | None = None
        raw_default = body.get("default_behavior")
        if raw_default is not None:
            if not isinstance(raw_default, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_BEHAVIOR",
                        "message": "default_behavior must be a string.",
                    },
                )
            try:
                next_default = HesCommandBehavior(raw_default.strip().upper())
            except ValueError:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_BEHAVIOR",
                        "message": f"Unsupported HesCommandBehavior '{raw_default}'.",
                    },
                )

        parsed_meter_modes: list[tuple[str, HesCommandBehavior]] = []
        raw_overrides = body.get("meter_behaviors")
        if raw_overrides is not None:
            if not isinstance(raw_overrides, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_METER_BEHAVIORS",
                        "message": "meter_behaviors must be a mapping of meter_serial to behavior.",
                    },
                )
            for serial, raw_mode in raw_overrides.items():
                if not isinstance(serial, str) or not serial.strip():
                    return JSONResponse(
                        status_code=400,
                        content={
                            "error": "INVALID_METER_SERIAL",
                            "message": "meter_behaviors keys must be non-empty meter serial strings.",
                        },
                    )
                if not isinstance(raw_mode, str):
                    return JSONResponse(
                        status_code=400,
                        content={
                            "error": "INVALID_BEHAVIOR",
                            "message": f"Behavior for meter '{serial}' must be a string.",
                        },
                    )
                try:
                    mode = HesCommandBehavior(raw_mode.strip().upper())
                except ValueError:
                    return JSONResponse(
                        status_code=400,
                        content={
                            "error": "INVALID_BEHAVIOR",
                            "message": f"Unsupported HesCommandBehavior '{raw_mode}'.",
                        },
                    )
                parsed_meter_modes.append((serial.strip(), mode))

        if next_default is not None:
            state.set_default_behavior(next_default)
        for clean_serial, mode in parsed_meter_modes:
            state.set_meter_behavior(clean_serial, mode)

        return JSONResponse(
            status_code=200,
            content={
                "hes_vendor": hes_vendor.value,
                "default_behavior": state.get_default_behavior().value,
                "meter_behaviors": state.snapshot_meter_behaviors(),
            },
        )

    @app.get("/sim/commands")
    async def list_recorded_commands() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "hes_vendor": hes_vendor.value,
                "default_behavior": state.get_default_behavior().value,
                "dispatched_count": state.dispatched_commands.total_count,
                "cancelled_count": state.cancelled_commands.total_count,
                "dispatched": [
                    {
                        "hes_command_id": r.hes_command_id,
                        "command_id": r.command_id,
                        "batch_id": r.batch_id,
                        "meter_serial": r.meter_serial,
                        "command_type": r.command_type,
                        "behavior": r.behavior.value,
                        "dispatch_mode": r.dispatch_mode.value,
                        "received_at_utc": r.received_at_utc.isoformat(),
                    }
                    for r in state.dispatched_commands.snapshot()
                ],
                "cancelled": [
                    {
                        "cancel_ack_id": c.cancel_ack_id,
                        "hes_command_id": c.hes_command_id,
                        "command_id": c.command_id,
                        "meter_serial": c.meter_serial,
                        "reason": c.reason,
                        "cancelled_at_utc": c.cancelled_at_utc.isoformat(),
                    }
                    for c in state.cancelled_commands.snapshot()
                ],
            },
        )

    return state


def _build_command_response(
    *,
    hes_command_id: str,
    behavior: HesCommandBehavior,
    dispatch_mode: HesDispatchMode,
    hes_vendor: HesVendor,
    duplicate: bool,
) -> JSONResponse:
    base: JsonDict = {
        "ackId": hes_command_id,
        "hes_command_id": hes_command_id,
        "hes_vendor": hes_vendor.value,
        "dispatch_mode": dispatch_mode.value,
        "duplicate": duplicate,
    }
    if behavior is HesCommandBehavior.SYNC_TERMINAL:
        base["status"] = "SUCCEEDED"
        base["reason_code"] = "HES_DISCONNECTED"
        base["detail"] = f"{hes_vendor.value} confirmed synchronous remote disconnect."
        return JSONResponse(status_code=200, content=base)
    if behavior is HesCommandBehavior.RELAY_FAULT:
        base["status"] = "FAILED"
        base["reason_code"] = "FAILED_RELAY_FAULT"
        base["detail"] = f"{hes_vendor.value} reported internal disconnect relay fault."
        return JSONResponse(status_code=200, content=base)
    if behavior is HesCommandBehavior.NO_RELAY:
        base["status"] = "FAILED"
        base["reason_code"] = "REJECTED_NO_DISCONNECT_RELAY"
        base["detail"] = f"{hes_vendor.value} meter does not support remote disconnect relay."
        return JSONResponse(status_code=200, content=base)
    base["status"] = "ACCEPTED"
    base["detail"] = (
        f"{hes_vendor.value} accepted async command (simulated timeout)."
        if behavior is HesCommandBehavior.TIMEOUT
        else f"{hes_vendor.value} accepted async command for field execution."
    )
    return JSONResponse(status_code=202, content=base)


__all__ = [
    "HesCancelledCommandRecord",
    "HesCommandBehavior",
    "HesDeviceCommandState",
    "HesDispatchedCommandRecord",
    "attach_hes_device_command_routes",
    "default_command_behavior_for_vendor",
]
