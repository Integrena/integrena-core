"""Pure HTTP FastAPI Operations Cockpit API (zero background worker loops)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from api._lifespan import build_production_lifespan
from api.ports import ApiRuntime
from api.routers import ALL_ROUTERS
from config import RuntimeSettings
from database import DatabaseError
from http_api import ApiPluginRuntimeExtensions, mount_plugin_routers
from plugins.api import ApiSolutionPlugin, compose_api_plugin_bundle, load_api_plugins
from security import scrub_string_value

logger = structlog.get_logger(__name__)


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(SQLAlchemyError)
    async def _handle_sqlalchemy_error(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        logger.exception(
            "ops_api_sqlalchemy_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database is temporarily unavailable.",
                    "remediation_hint": "Verify PostgreSQL connectivity and connection pool health.",
                }
            },
        )

    @app.exception_handler(DatabaseError)
    async def _handle_database_error(request: Request, exc: DatabaseError) -> JSONResponse:
        logger.exception(
            "ops_api_database_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database encountered an error.",
                    "remediation_hint": "Verify PostgreSQL connectivity and query health.",
                }
            },
        )

    @app.exception_handler(TimeoutError)
    async def _handle_timeout_error(request: Request, exc: TimeoutError) -> JSONResponse:
        logger.exception(
            "ops_api_timeout_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "UPSTREAM_TIMEOUT",
                    "message": "Operational backend timed out while serving the request.",
                    "remediation_hint": "Retry the request or inspect PostgreSQL/Temporal/IdP latency.",
                }
            },
        )


def create_app(
    settings: RuntimeSettings | None = None,
    *,
    runtime: ApiRuntime | None = None,
    plugins: Sequence[ApiSolutionPlugin] | None = None,
    plugin_extensions: ApiPluginRuntimeExtensions | None = None,
) -> FastAPI:
    """Build the pure HTTP Operations Cockpit FastAPI application.

    Strict API/Worker Decoupling: zero background pollers, queue consumers, or Temporal
    worker loops are ever started in FastAPI lifespan. Protected /api/v1/* endpoints fail
    closed with HTTP 503 when ``runtime`` or ``runtime.authz_runtime`` is not wired.
    """
    resolved = settings or RuntimeSettings.from_env()
    if runtime is not None and runtime.plugin_bundle is not None:
        if plugins is not None:
            raise ValueError(
                "Cannot pass both 'plugins' and a 'runtime' that already defines 'plugin_bundle'."
            )
        plugin_bundle = runtime.plugin_bundle
        resolved_plugins = (
            load_api_plugins(plugin_bundle.plugin_names) if plugin_bundle.plugin_names else ()
        )
        hydrated_runtime = runtime
    else:
        resolved_plugins = (
            tuple(plugins) if plugins is not None else load_api_plugins(resolved.enabled_solutions)
        )
        plugin_bundle = compose_api_plugin_bundle(resolved_plugins)
        if runtime is None:
            hydrated_runtime = ApiRuntime(
                authz_runtime=None,
                plugin_bundle=plugin_bundle,
            )
        else:
            hydrated_runtime = replace(runtime, plugin_bundle=plugin_bundle)

    if plugin_extensions is not None:
        hydrated_runtime = replace(hydrated_runtime, plugin_extensions=plugin_extensions)

    app = FastAPI(
        title=plugin_bundle.api_title,
        version="0.1.0",
    )
    app.state.settings = resolved
    app.state.api_host = hydrated_runtime
    _register_exception_handlers(app)

    for router in ALL_ROUTERS:
        app.include_router(router)
    mount_plugin_routers(app, resolved_plugins)

    return app


def create_production_app(
    settings: RuntimeSettings | None = None,
    *,
    plugins: Sequence[ApiSolutionPlugin] | None = None,
) -> FastAPI:
    """Production Composition Root wiring pure HTTP clients, DB pool, and Local PDP via lifespan."""
    resolved = settings or RuntimeSettings.from_env()
    resolved_plugins = (
        tuple(plugins) if plugins is not None else load_api_plugins(resolved.enabled_solutions)
    )
    plugin_bundle = compose_api_plugin_bundle(resolved_plugins)

    app = FastAPI(
        title=plugin_bundle.api_title,
        version="0.1.0",
        lifespan=build_production_lifespan(
            resolved=resolved,
            resolved_plugins=resolved_plugins,
            plugin_bundle=plugin_bundle,
        ),
    )
    app.state.settings = resolved
    app.state.api_host = ApiRuntime(authz_runtime=None)
    _register_exception_handlers(app)

    for router in ALL_ROUTERS:
        app.include_router(router)
    mount_plugin_routers(app, resolved_plugins)

    return app
