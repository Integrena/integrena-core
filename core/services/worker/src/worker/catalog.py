"""Declarative workflow & stream-trigger catalog discovery driven by WorkerSolutionPlugin."""

from __future__ import annotations

from collections.abc import Sequence
from types import ModuleType

from notification import NOTIFICATION_PASSTHROUGH_MODULES
from notification.temporal import workflows as notification_workflows
from plugins.worker import WorkerSolutionPlugin, load_worker_plugins
from temporal import WorkflowCatalog, discover_workflow_catalog


def build_cell_workflow_catalog(plugins: Sequence[WorkerSolutionPlugin]) -> WorkflowCatalog:
    """Discover all ``@workflow_tier`` and ``@stream_trigger`` workflows in platform + plugins."""
    modules: list[ModuleType] = [notification_workflows]
    for plugin in plugins:
        modules.extend(plugin.workflow_modules())
    return discover_workflow_catalog(*modules)


def build_cell_passthrough_modules(plugins: Sequence[WorkerSolutionPlugin]) -> tuple[str, ...]:
    """Return deduplicated Temporal sandbox passthrough modules for platform + plugins."""
    ordered: list[str] = []
    seen: set[str] = set()
    for mod_name in (
        *NOTIFICATION_PASSTHROUGH_MODULES,
        *(m for plugin in plugins for m in plugin.passthrough_modules()),
    ):
        clean = mod_name.strip()
        if clean and clean not in seen:
            seen.add(clean)
            ordered.append(clean)
    return tuple(ordered)


def default_cell_workflow_catalog(
    enabled_solutions: Sequence[str] = (),
) -> WorkflowCatalog:
    """Discover workflows from built-in platform notification + requested solution plugins."""
    plugins = load_worker_plugins(tuple(enabled_solutions))
    return build_cell_workflow_catalog(plugins)
