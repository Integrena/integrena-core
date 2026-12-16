"""Declarative workflow & stream-trigger catalog discovery for the Utility Cell Composition Root."""

from __future__ import annotations

from energy_workflows import workflows as energy_workflows
from energy_workflows.workflows import ENERGY_PASSTHROUGH_MODULES
from notification import NOTIFICATION_PASSTHROUGH_MODULES
from notification.temporal import workflows as notification_workflows
from temporal import WorkflowCatalog, discover_workflow_catalog

CELL_PASSTHROUGH_MODULES: tuple[str, ...] = (
    *ENERGY_PASSTHROUGH_MODULES,
    *NOTIFICATION_PASSTHROUGH_MODULES,
)


def default_cell_workflow_catalog() -> WorkflowCatalog:
    """Discover all ``@workflow_tier`` and ``@stream_trigger`` workflows in Energy + Notification."""
    return discover_workflow_catalog(energy_workflows, notification_workflows)
