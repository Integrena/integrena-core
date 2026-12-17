"""Self-Service Connections FastAPI router package preserving static route precedence."""

from __future__ import annotations

from fastapi import APIRouter

from api.routers.connections import connections_routes, entities_routes, entity_records_routes

router = APIRouter()
# Register connections_routes FIRST so static paths (/health, /catalog) precede /{connection_id}.
router.include_router(connections_routes.router)
router.include_router(entities_routes.router)
router.include_router(entity_records_routes.router)

__all__ = ["router"]
