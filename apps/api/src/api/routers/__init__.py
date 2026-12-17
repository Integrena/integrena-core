"""FastAPI router registry for the Pure HTTP Energy Operations Cockpit API."""

from api.routers import (
    audit_log,
    batches,
    connections,
    data,
    deliveries,
    energy_operations,
    extractions,
    health,
    lineage,
    meter_events,
    notifications,
    pipelines,
    policies,
    replay,
    webhooks,
    workflows,
)

ALL_ROUTERS = (
    health.router,
    pipelines.router,
    extractions.router,
    batches.router,
    lineage.router,
    data.router,
    replay.router,
    deliveries.router,
    policies.router,
    energy_operations.router,
    meter_events.router,
    connections.router,
    webhooks.router,
    workflows.router,
    notifications.router,
    audit_log.router,
)

__all__ = ["ALL_ROUTERS"]
