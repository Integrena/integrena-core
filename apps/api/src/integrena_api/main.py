"""FastAPI application factory for Integrena Energy Operations Cockpit (100% pure HTTP serving)."""

from __future__ import annotations

from fastapi import FastAPI
from pydantic import BaseModel

from integrena_runtime import CellSettings


class HealthzResponse(BaseModel):
    """Liveness response for Kubernetes probes."""

    status: str
    utility_id: str
    env: str


def create_app(settings: CellSettings | None = None) -> FastAPI:
    """Creates a stateless FastAPI application instance with zero background worker loops."""
    resolved = settings or CellSettings.from_env()
    app = FastAPI(
        title="Integrena Energy Operations Cockpit API",
        version="0.1.0",
    )

    @app.get("/healthz", response_model=HealthzResponse, tags=["System"])
    async def healthz() -> HealthzResponse:
        return HealthzResponse(
            status="ok",
            utility_id=resolved.utility_id,
            env=resolved.env.value,
        )

    return app
