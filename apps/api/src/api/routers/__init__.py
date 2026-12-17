"""Layer-1 FastAPI router registry for the Pure HTTP Operations Cockpit API."""

from api.routers import (
    audit_log,
    connections,
    deliveries,
    health,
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
    replay.router,
    deliveries.router,
    policies.router,
    connections.router,
    webhooks.router,
    workflows.router,
    notifications.router,
    audit_log.router,
)

__all__ = ["ALL_ROUTERS"]
