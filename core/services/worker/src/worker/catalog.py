"""Declarative workflow & stream-trigger catalog discovery driven by ModuleManifest + WorkerModuleSpec."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import ModuleType

from notification import NOTIFICATION_PASSTHROUGH_MODULES
from notification.temporal import workflows as notification_workflows
from runtime import ModuleManifest, StreamTriggerSpec, load_module_manifests
from runtime.worker import (
    WorkerModuleSpec,
    resolve_worker_modules,
    validate_stream_triggers_against_catalog,
)
from temporal import WorkflowCatalog, discover_workflow_catalog


def build_cell_workflow_catalog(worker_modules: Sequence[WorkerModuleSpec]) -> WorkflowCatalog:
    """Discover all ``@workflow_tier`` workflows across platform + enabled worker modules."""
    modules: list[ModuleType] = [notification_workflows]
    explicit_classes: list[type[object]] = []
    for mod_spec in worker_modules:
        modules.extend(mod_spec.workflow_modules)
        explicit_classes.extend(mod_spec.workflow_classes)
    discovered = discover_workflow_catalog(*modules)
    if not explicit_classes:
        return discovered
    return WorkflowCatalog.from_workflows((*discovered.all_workflows(), *explicit_classes))


def build_cell_passthrough_modules(manifests: Sequence[ModuleManifest]) -> tuple[str, ...]:
    """Return deduplicated Temporal sandbox passthrough modules for platform + manifests."""
    ordered: list[str] = []
    seen: set[str] = set()
    for mod_name in (
        *NOTIFICATION_PASSTHROUGH_MODULES,
        *(m for manifest in manifests for m in manifest.passthrough_modules),
    ):
        clean = mod_name.strip()
        if clean and clean not in seen:
            seen.add(clean)
            ordered.append(clean)
    return tuple(ordered)


def build_cell_stream_triggers(
    manifests: Sequence[ModuleManifest],
    workflow_catalog: WorkflowCatalog,
) -> Mapping[str, StreamTriggerSpec]:
    """Validate and index declarative ``ModuleManifest.stream_triggers`` against ``WorkflowCatalog``."""
    return validate_stream_triggers_against_catalog(manifests, workflow_catalog)


def default_cell_workflow_catalog(
    enabled_modules: Sequence[str] = (),
) -> WorkflowCatalog:
    """Discover workflows from built-in platform notification + requested enabled modules."""
    manifests = load_module_manifests(tuple(enabled_modules))
    worker_modules = resolve_worker_modules(manifests)
    return build_cell_workflow_catalog(worker_modules)


def default_cell_stream_triggers(
    enabled_modules: Sequence[str] = (),
) -> Mapping[str, StreamTriggerSpec]:
    """Validate and return declarative stream triggers for the requested enabled modules."""
    manifests = load_module_manifests(tuple(enabled_modules))
    worker_modules = resolve_worker_modules(manifests)
    wf_catalog = build_cell_workflow_catalog(worker_modules)
    return build_cell_stream_triggers(manifests, wf_catalog)
