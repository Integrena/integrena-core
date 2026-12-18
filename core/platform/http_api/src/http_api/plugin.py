"""Strongly-typed ApiHttpPlugin protocol, fail-closed extension composer, and router mounter."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol, runtime_checkable

from fastapi import APIRouter, FastAPI
from fastapi.routing import _IncludedRouter
from starlette.routing import BaseRoute, Mount, Route, WebSocketRoute

from audit import RawEventAuditRepositoryPort
from config import RuntimeSettings
from connections import ConnectionRepositoryPort
from database import SessionProviderPort
from http_api.composites import (
    CompositeCommandCorrelationResolver,
    CompositeDeliveryWorkflowIdResolver,
    CompositePipelineMetricsProvider,
    CompositeWorkflowPipelineEnricher,
    CompositeWorkflowRunPresentationResolver,
)
from http_api.extension_ports import (
    CommandCorrelationResolverPort,
    DeliveryWorkflowIdResolverPort,
    PipelineMetricsProviderPort,
    WorkflowPipelineEnricherPort,
    WorkflowRunPresentationResolverPort,
)
from http_api.ports import (
    IngressTemporalDispatcherPort,
    PlatformOpsStorePort,
    ReplayWorkflowDispatcherPort,
    TemporalWorkflowQueryPort,
    WorkflowOperationsPort,
)
from plugins.api import ApiSolutionPlugin
from policies import PolicyRepositoryPort
from replay import ReplayStage, StageReplayProcessorPort
from storage import ObjectStoragePort


@dataclass(frozen=True)
class ApiPluginRuntimeContext:
    """Layer-1 infrastructure & ports passed to ApiHttpPlugin.build_runtime_extensions()."""

    settings: RuntimeSettings
    db_provider: SessionProviderPort | None = None
    platform_ops_store: PlatformOpsStorePort | None = None
    object_storage: ObjectStoragePort | None = None
    workflow_query: TemporalWorkflowQueryPort | None = None
    workflow_ops: WorkflowOperationsPort | None = None
    replay_dispatcher: ReplayWorkflowDispatcherPort | None = None
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None
    connection_repo: ConnectionRepositoryPort | None = None
    raw_event_repo: RawEventAuditRepositoryPort | None = None
    policy_repo: PolicyRepositoryPort | None = None


_EMPTY_PLUGIN_STATE: Mapping[str, object] = MappingProxyType({})
_PATH_PARAM_RE = re.compile(r"\{[^}:]+(?::([^}]+))?\}")


@dataclass(frozen=True)
class ApiPluginRuntimeExtensions:
    """Runtime ports, replay processors, plugin state, and LIFO closers returned by plugins."""

    command_correlation_resolver: CommandCorrelationResolverPort | None = None
    pipeline_metrics_provider: PipelineMetricsProviderPort | None = None
    delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None
    workflow_pipeline_enricher: WorkflowPipelineEnricherPort | None = None
    workflow_presentation_resolver: WorkflowRunPresentationResolverPort | None = None
    replay_processors: tuple[StageReplayProcessorPort, ...] = ()
    plugin_state: Mapping[str, object] = _EMPTY_PLUGIN_STATE
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()


@runtime_checkable
class ApiHttpPlugin(Protocol):
    """FastAPI-capable vertical plugin extension layered over ApiSolutionPlugin."""

    @property
    def name(self) -> str: ...

    def build_http_routers(self) -> tuple[APIRouter, ...]: ...

    def build_runtime_extensions(
        self, ctx: ApiPluginRuntimeContext
    ) -> ApiPluginRuntimeExtensions: ...


def compose_api_plugin_extensions(
    extensions_by_plugin: Sequence[tuple[str, ApiPluginRuntimeExtensions]],
) -> ApiPluginRuntimeExtensions:
    """Compose plugin runtime extensions with fail-closed stage and state conflict checks."""
    cmd_resolvers: list[CommandCorrelationResolverPort] = []
    metric_providers: list[PipelineMetricsProviderPort] = []
    delivery_resolvers: list[DeliveryWorkflowIdResolverPort] = []
    wf_enrichers: list[WorkflowPipelineEnricherPort] = []
    wf_presenters: list[WorkflowRunPresentationResolverPort] = []
    replay_processors: list[StageReplayProcessorPort] = []
    seen_stages: dict[ReplayStage, str] = {}
    plugin_state: dict[str, object] = {}
    state_owners: dict[str, str] = {}
    closers: list[tuple[str, Callable[[], Awaitable[None]]]] = []

    seen_plugins: set[str] = set()
    for plugin_name, ext in extensions_by_plugin:
        clean_plugin = plugin_name.strip().lower()
        if not clean_plugin:
            raise ValueError("Plugin name must be non-empty when composing runtime extensions.")
        if clean_plugin in seen_plugins:
            raise ValueError(f"Duplicate ApiHttpPlugin runtime extensions for '{clean_plugin}'.")
        seen_plugins.add(clean_plugin)
        if ext.command_correlation_resolver is not None:
            cmd_resolvers.append(ext.command_correlation_resolver)
        if ext.pipeline_metrics_provider is not None:
            metric_providers.append(ext.pipeline_metrics_provider)
        if ext.delivery_workflow_id_resolver is not None:
            delivery_resolvers.append(ext.delivery_workflow_id_resolver)
        if ext.workflow_pipeline_enricher is not None:
            wf_enrichers.append(ext.workflow_pipeline_enricher)
        if ext.workflow_presentation_resolver is not None:
            wf_presenters.append(ext.workflow_presentation_resolver)
        for processor in ext.replay_processors:
            if processor.stage in seen_stages:
                raise ValueError(
                    f"Duplicate replay processor for stage '{processor.stage.value}' "
                    f"(already registered by plugin '{seen_stages[processor.stage]}', "
                    f"conflicting plugin '{clean_plugin}')."
                )
            seen_stages[processor.stage] = clean_plugin
            replay_processors.append(processor)
        for key, value in ext.plugin_state.items():
            clean_key = key.strip().lower()
            if not clean_key:
                raise ValueError(f"Plugin '{clean_plugin}' registered an empty plugin_state key.")
            if clean_key in state_owners:
                raise ValueError(
                    f"Duplicate plugin_state key '{clean_key}' claimed by both "
                    f"'{state_owners[clean_key]}' and '{clean_plugin}'."
                )
            state_owners[clean_key] = clean_plugin
            plugin_state[clean_key] = value
        closers.extend(ext.closers)

    return ApiPluginRuntimeExtensions(
        command_correlation_resolver=(
            cmd_resolvers[0]
            if len(cmd_resolvers) == 1
            else CompositeCommandCorrelationResolver(cmd_resolvers)
            if cmd_resolvers
            else None
        ),
        pipeline_metrics_provider=(
            metric_providers[0]
            if len(metric_providers) == 1
            else CompositePipelineMetricsProvider(metric_providers)
            if metric_providers
            else None
        ),
        delivery_workflow_id_resolver=(
            delivery_resolvers[0]
            if len(delivery_resolvers) == 1
            else CompositeDeliveryWorkflowIdResolver(delivery_resolvers)
            if delivery_resolvers
            else None
        ),
        workflow_pipeline_enricher=(
            wf_enrichers[0]
            if len(wf_enrichers) == 1
            else CompositeWorkflowPipelineEnricher(wf_enrichers)
            if wf_enrichers
            else None
        ),
        workflow_presentation_resolver=(
            wf_presenters[0]
            if len(wf_presenters) == 1
            else CompositeWorkflowRunPresentationResolver(wf_presenters)
            if wf_presenters
            else None
        ),
        replay_processors=tuple(replay_processors),
        plugin_state=MappingProxyType(plugin_state),
        closers=tuple(closers),
    )


def _normalize_route_path(path: str) -> str:
    stripped = path.rstrip("/") or "/"
    return _PATH_PARAM_RE.sub(
        lambda match: f"{{:{match.group(1)}}}" if match.group(1) else "{}",
        stripped,
    )


def _iter_route_signatures(
    routes: Sequence[BaseRoute],
    *,
    prefix: str = "",
) -> list[tuple[str, str]]:
    sigs: list[tuple[str, str]] = []
    for route in routes:
        if isinstance(route, _IncludedRouter):
            nested_prefix = f"{prefix}{route.include_context.prefix}"
            sigs.extend(_iter_route_signatures(route.original_router.routes, prefix=nested_prefix))
        elif isinstance(route, Route):
            norm_path = _normalize_route_path(f"{prefix}{route.path}")
            for method in sorted(route.methods or ()):
                sigs.append((method.upper(), norm_path))
        elif isinstance(route, WebSocketRoute):
            sigs.append(("WEBSOCKET", _normalize_route_path(f"{prefix}{route.path}")))
        elif isinstance(route, Mount):
            sigs.append(("MOUNT", _normalize_route_path(f"{prefix}{route.path}")))
    return sigs


def mount_plugin_routers(app: FastAPI, plugins: Sequence[ApiSolutionPlugin]) -> None:
    """Mount routers contributed by ApiHttpPlugin instances with fail-closed conflict checks."""
    existing: set[tuple[str, str]] = set(_iter_route_signatures(app.routes))
    for plugin in plugins:
        if not isinstance(plugin, ApiHttpPlugin):
            continue
        for router in plugin.build_http_routers():
            incoming_list = _iter_route_signatures(router.routes)
            seen_in_router: set[tuple[str, str]] = set()
            duplicates: set[tuple[str, str]] = set()
            for sig in incoming_list:
                if sig in existing or sig in seen_in_router:
                    duplicates.add(sig)
                seen_in_router.add(sig)
            if duplicates:
                raise ValueError(
                    f"Plugin '{plugin.name}' attempted to mount conflicting HTTP routes: "
                    f"{sorted(duplicates)}."
                )
            app.include_router(router)
            existing.update(seen_in_router)
