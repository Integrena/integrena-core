"""Composed FastAPI router package for Unified Webhook Ingress and Endpoint Administration."""

from __future__ import annotations

from fastapi import APIRouter

from api.routers.webhooks import admin_routes, ingress_routes
from api.routers.webhooks.ingress_routes import MAX_WEBHOOK_BODY_BYTES

router = APIRouter()
router.include_router(ingress_routes.router)
router.include_router(admin_routes.router)

__all__ = [
    "MAX_WEBHOOK_BODY_BYTES",
    "router",
]
