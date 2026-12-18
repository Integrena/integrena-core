"""Pure HTTP FastAPI router for native Workflow Runs & Schedules inspection and audited controls."""

from __future__ import annotations

from fastapi import APIRouter

from api.routers.workflows.collection import router as collection_router
from api.routers.workflows.controls_and_detail import router as detail_router
from api.routers.workflows.schedules import router as schedules_router

router = APIRouter()

# Keep static /catalog and /schedules routes registered ahead of catch-all /{workflow_id:path}.
router.include_router(collection_router)
router.include_router(schedules_router)
router.include_router(detail_router)

__all__ = ["router"]
