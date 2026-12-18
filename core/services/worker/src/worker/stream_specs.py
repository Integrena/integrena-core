"""Stream trigger spec resolution against worker CLI flags and module manifests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from runtime import StreamTriggerSpec, load_module_manifests
from runtime.worker import resolve_worker_modules
from worker.catalog import build_cell_stream_triggers, build_cell_workflow_catalog
from worker.cli import WorkerCliOptions


def resolve_stream_specs(
    options: WorkerCliOptions,
    *,
    stream_triggers: Mapping[str, StreamTriggerSpec] | None = None,
    enabled_modules: Sequence[str] | None = None,
) -> tuple[tuple[StreamTriggerSpec, str, str], ...]:
    """Resolve and validate selected ``StreamTriggerSpec`` bindings from CLI/manifest metadata."""
    if stream_triggers is not None:
        triggers_map = stream_triggers
    else:
        manifests = load_module_manifests(() if enabled_modules is None else enabled_modules)
        wf_catalog = build_cell_workflow_catalog(resolve_worker_modules(manifests))
        triggers_map = build_cell_stream_triggers(manifests, wf_catalog)

    if options.stream_trigger is not None:
        spec = triggers_map.get(options.stream_trigger.strip().lower())
        if spec is None:
            registered = ", ".join(sorted(triggers_map)) or "none"
            raise ValueError(
                f"Unknown stream trigger '{options.stream_trigger}' (registered: {registered})."
            )
        topic = options.stream_topic or spec.topic
        group_id = options.stream_consumer_group or spec.consumer_group
        return ((spec, topic, group_id),)

    all_triggers = tuple(triggers_map.values())
    if not all_triggers:
        raise ValueError("No stream triggers are registered in enabled module manifests.")
    if len(all_triggers) > 1 and (
        options.stream_topic is not None or options.stream_consumer_group is not None
    ):
        raise ValueError(
            "--topic and --consumer-group overrides require --trigger when multiple stream "
            "triggers are registered."
        )
    return tuple(
        (
            spec,
            options.stream_topic or spec.topic,
            options.stream_consumer_group or spec.consumer_group,
        )
        for spec in all_triggers
    )


__all__ = ["resolve_stream_specs"]
