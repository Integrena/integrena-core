"""Composition root for the read-only Energy Operations Cockpit query repository."""

from __future__ import annotations

from energy.entities.repositories.ops_read.batches_extractions import _OpsBatchesExtractionsMixin
from energy.entities.repositories.ops_read.cim_locations import _OpsCimLocationsMixin
from energy.entities.repositories.ops_read.device_commands import _OpsDeviceCommandsMixin
from energy.entities.repositories.ops_read.grid_topology import _OpsGridTopologyMixin
from energy.entities.repositories.ops_read.meter_events import _OpsMeterEventsMixin
from energy.entities.repositories.ops_read.meters_bindings import _OpsMetersBindingsMixin
from energy.entities.repositories.ops_read.metrics_quality import _OpsMetricsQualityMixin
from energy.entities.repositories.ops_read.orders import _OpsOrdersMixin


class SqlAlchemyOpsReadRepository(
    _OpsMetricsQualityMixin,
    _OpsBatchesExtractionsMixin,
    _OpsMeterEventsMixin,
    _OpsOrdersMixin,
    _OpsDeviceCommandsMixin,
    _OpsMetersBindingsMixin,
    _OpsCimLocationsMixin,
    _OpsGridTopologyMixin,
):
    """Read-only SQLAlchemy query repository for Energy Operations Cockpit views."""
