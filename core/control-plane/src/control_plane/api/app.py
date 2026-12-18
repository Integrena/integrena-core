"""Dedicated FastAPI application factory for the Multi-Tenant SaaS Control Plane."""

from __future__ import annotations

from types import MappingProxyType

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from control_plane.api.deps import ControlPlaneRuntime
from control_plane.api.routes import identity_public, shards, subscriptions, tenants, users
from database import DatabaseError
from http_api import ApiHostServices, AuthzRuntimePort
from http_api.module_extensions import ApiModuleExtensions


async def _handle_db_unavailable(request: Request, exc: Exception) -> JSONResponse:
    del request, exc
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={
            "detail": {
                "code": "DATABASE_UNAVAILABLE",
                "message": "Control Plane persistence is temporarily unavailable.",
            }
        },
    )


def create_control_plane_app(
    *,
    runtime: ControlPlaneRuntime,
    authz_runtime: AuthzRuntimePort | None,
    trusted_proxy_cidrs: tuple[str, ...] = (),
) -> FastAPI:
    """Assemble the fail-closed SaaS Control Plane FastAPI application."""
    app = FastAPI(title="Integrena SaaS Control Plane API", version="0.1.0")
    app.add_exception_handler(DatabaseError, _handle_db_unavailable)
    app.add_exception_handler(SQLAlchemyError, _handle_db_unavailable)
    app.add_exception_handler(TimeoutError, _handle_db_unavailable)
    app.state.api_host = ApiHostServices(
        authz_runtime=authz_runtime,
        trusted_proxy_cidrs=trusted_proxy_cidrs,
        module_extensions=ApiModuleExtensions(
            module_state=MappingProxyType({"control_plane": runtime}),
        ),
    )
    app.include_router(shards.router)
    app.include_router(tenants.router)
    app.include_router(subscriptions.router)
    app.include_router(users.router)
    app.include_router(identity_public.router)
    return app


__all__ = ["create_control_plane_app"]
