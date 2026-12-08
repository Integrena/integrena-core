"""FastAPI router registry for the Pure HTTP Energy Operations Cockpit API."""

from api.routers import (
    audit_log,
    batches,
    connections,
    deliveries,
    extractions,
    health,
    lineage,
    outages,
    pipelines,
    replay,
)

ALL_ROUTERS = (
    health.router,
    pipelines.router,
    extractions.router,
    batches.router,
    lineage.router,
    replay.router,
    deliveries.router,
    outages.router,
    connections.router,
    audit_log.router,
)

__all__ = ["ALL_ROUTERS"]
