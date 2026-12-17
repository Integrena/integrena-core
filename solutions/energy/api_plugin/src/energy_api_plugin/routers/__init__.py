"""FastAPI router registry contributed by EnergyApiPlugin.build_http_routers()."""

from __future__ import annotations

from fastapi import APIRouter

from energy_api_plugin.routers import (
    batches,
    connection_entity_records,
    data,
    energy_operations,
    extractions,
    health_overview,
    lineage,
    meter_events,
)

ENERGY_ROUTERS: tuple[APIRouter, ...] = (
    health_overview.router,
    extractions.router,
    batches.router,
    lineage.router,
    data.router,
    energy_operations.router,
    meter_events.router,
    connection_entity_records.router,
)

__all__ = ["ENERGY_ROUTERS"]
