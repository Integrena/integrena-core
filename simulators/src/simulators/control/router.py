"""FastAPI Control Plane router mounted at /sim exposing live component configuration & reconciliation."""

from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError
from simulators.common.http_helpers import parse_json_object
from simulators.common.operating_mode import (
    ComponentModeUpdate,
    ComponentPreset,
    HealthProfile,
    LoadProfile,
)
from simulators.control.registry import ComponentSimulatorRegistry


def _parse_mode_update(body: JsonDict) -> Result[ComponentModeUpdate, DomainError]:
    load_val: LoadProfile | None = None
    health_val: HealthProfile | None = None
    preset_val: ComponentPreset | None = None

    raw_load = body.get("load_profile")
    if raw_load is not None:
        if not isinstance(raw_load, str):
            return Result.fail(
                ValidationError(
                    code="INVALID_LOAD_PROFILE",
                    message="load_profile must be a string.",
                    remediation_hint="Use PAUSED, NORMAL, PEAK, or CRITICAL.",
                )
            )
        try:
            load_val = LoadProfile(raw_load.strip().upper())
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_LOAD_PROFILE",
                    message=f"Unknown load_profile '{raw_load}'.",
                    remediation_hint="Use PAUSED, NORMAL, PEAK, or CRITICAL.",
                )
            )

    raw_health = body.get("health_profile")
    if raw_health is not None:
        if not isinstance(raw_health, str):
            return Result.fail(
                ValidationError(
                    code="INVALID_HEALTH_PROFILE",
                    message="health_profile must be a string.",
                    remediation_hint="Use HEALTHY, DEGRADED, or FAULTED.",
                )
            )
        try:
            health_val = HealthProfile(raw_health.strip().upper())
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_HEALTH_PROFILE",
                    message=f"Unknown health_profile '{raw_health}'.",
                    remediation_hint="Use HEALTHY, DEGRADED, or FAULTED.",
                )
            )

    raw_preset = body.get("preset")
    if raw_preset is not None:
        if not isinstance(raw_preset, str):
            return Result.fail(
                ValidationError(
                    code="INVALID_PRESET",
                    message="preset must be a string.",
                    remediation_hint="Use PAUSED, NORMAL, PEAK, CRITICAL, DEGRADED, CRITICAL_DEGRADED, or FAULTED.",
                )
            )
        try:
            preset_val = ComponentPreset(raw_preset.strip().upper())
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_PRESET",
                    message=f"Unknown preset '{raw_preset}'.",
                    remediation_hint="Use PAUSED, NORMAL, PEAK, CRITICAL, DEGRADED, CRITICAL_DEGRADED, or FAULTED.",
                )
            )

    def _opt_int(key: str) -> Result[int | None, DomainError]:
        val = body.get(key)
        if val is None:
            return Result.ok(None)
        if isinstance(val, bool) or not isinstance(val, int):
            return Result.fail(
                ValidationError(
                    code="INVALID_INTEGER",
                    message=f"Field '{key}' must be an integer.",
                    remediation_hint=f"Provide an integer value for '{key}'.",
                )
            )
        return Result.ok(val)

    epm_res = _opt_int("events_per_minute")
    if epm_res.is_err:
        return Result.fail(epm_res.unwrap_err())
    bs_res = _opt_int("batch_size")
    if bs_res.is_err:
        return Result.fail(bs_res.unwrap_err())
    ps_res = _opt_int("page_size")
    if ps_res.is_err:
        return Result.fail(ps_res.unwrap_err())
    ae_res = _opt_int("auth_expire_every_n")
    if ae_res.is_err:
        return Result.fail(ae_res.unwrap_err())

    raw_wh_url = body.get("target_webhook_url")
    if raw_wh_url is not None and not isinstance(raw_wh_url, str):
        return Result.fail(
            ValidationError(
                code="INVALID_WEBHOOK_URL",
                message="target_webhook_url must be a string.",
                remediation_hint="Provide an http(s):// URL string.",
            )
        )
    raw_wh_secret = body.get("webhook_secret")
    if raw_wh_secret is not None and not isinstance(raw_wh_secret, str):
        return Result.fail(
            ValidationError(
                code="INVALID_WEBHOOK_SECRET",
                message="webhook_secret must be a string.",
                remediation_hint="Provide a non-empty webhook signing secret string.",
            )
        )

    return Result.ok(
        ComponentModeUpdate(
            load_profile=load_val,
            health_profile=health_val,
            preset=preset_val,
            events_per_minute=epm_res.unwrap(),
            batch_size=bs_res.unwrap(),
            page_size=ps_res.unwrap(),
            auth_expire_every_n=ae_res.unwrap(),
            target_webhook_url=raw_wh_url,
            webhook_secret=raw_wh_secret,
        )
    )


def _error_response(err: DomainError) -> JSONResponse:
    status = 404 if isinstance(err, NotFoundError) else 400
    return JSONResponse(
        status_code=status,
        content={
            "error": err.code,
            "message": err.message,
            "remediation_hint": err.remediation_hint,
        },
    )


def create_control_plane_app(registry: ComponentSimulatorRegistry) -> FastAPI:
    """Create the FastAPI Control Plane sub-application mounted at /sim."""
    app = FastAPI(title="Integrena Utility Simulator Control Plane")

    @app.get("/components")
    async def list_components() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "components": [snap.to_json_dict() for snap in registry.list_snapshots()],
            },
        )

    @app.patch("/components/{component_id}")
    async def patch_component(component_id: str, request: Request) -> Response:
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        upd_res = _parse_mode_update(body_res.unwrap())
        if upd_res.is_err:
            return _error_response(upd_res.unwrap_err())
        cfg_res = registry.configure_component(component_id, upd_res.unwrap())
        if cfg_res.is_err:
            return _error_response(cfg_res.unwrap_err())
        return JSONResponse(status_code=200, content=cfg_res.unwrap().to_json_dict())

    @app.post("/components/bulk-configure")
    async def bulk_configure(request: Request) -> Response:
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        raw_body = body_res.unwrap()
        raw_components = raw_body.get("components")
        if not isinstance(raw_components, dict) or not raw_components:
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_BULK_PAYLOAD",
                    "message": "Field 'components' must be a non-empty object mapping component_id -> config.",
                },
            )
        parsed_updates: dict[str, ComponentModeUpdate] = {}
        for comp_id, raw_cfg in raw_components.items():
            if not isinstance(raw_cfg, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_BULK_ENTRY",
                        "message": f"Configuration for '{comp_id}' must be a JSON object.",
                    },
                )
            upd_res = _parse_mode_update(raw_cfg)
            if upd_res.is_err:
                return _error_response(upd_res.unwrap_err())
            parsed_updates[comp_id] = upd_res.unwrap()

        bulk_res = registry.bulk_configure(parsed_updates)
        if bulk_res.is_err:
            return _error_response(bulk_res.unwrap_err())
        return JSONResponse(
            status_code=200,
            content={"components": [s.to_json_dict() for s in bulk_res.unwrap()]},
        )

    @app.post("/components/{component_id}/tick")
    async def tick_component(component_id: str) -> Response:
        tick_res = await registry.tick_component(component_id)
        if tick_res.is_err:
            return _error_response(tick_res.unwrap_err())
        return JSONResponse(status_code=200, content=tick_res.unwrap().to_json_dict())

    @app.get("/reconcile")
    async def reconcile() -> JSONResponse:
        return JSONResponse(status_code=200, content=registry.reconcile().to_json_dict())

    @app.post("/reset")
    async def reset_all() -> JSONResponse:
        registry.reset_all()
        return JSONResponse(
            status_code=200,
            content={
                "status": "reset",
                "components": [s.to_json_dict() for s in registry.list_snapshots()],
            },
        )

    return app
