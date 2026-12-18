"""Lifecycle-managed Layer-1 WorkerDependencies container and teardown helper."""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType

import httpx
import structlog
from temporalio.client import Client
from temporalio.client import Interceptor as ClientInterceptor
from temporalio.worker import Interceptor as WorkerInterceptor

from audit import DatabaseProviderRawEventRepository
from config import RuntimeSettings
from connections import (
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
)
from database import SessionProviderPort
from delivery_ledger import (
    DatabaseProviderDeliveryLedgerRepository,
    TwoPhaseDeliveryExecutor,
)
from entity_map import DatabaseProviderGlobalEntityMapRepository
from http_client import DistributedOAuth2TokenManager, ResilientHttpClient, SoapMtlsClient
from notification import NotificationActivities, NotificationRetentionService
from pubsub import ConnectionBrokerPool
from runtime import ModuleManifest, StreamTriggerSpec
from runtime.worker import (
    RuntimeContext,
    WorkerModuleBundle,
    WorkerModuleSpec,
    WorkerTenancyBundle,
)
from secret_store import SecretProviderPort
from security import scrub_string_value
from storage.claim_check import ClaimCheckRouter
from storage.ports import ObjectStoragePort
from temporal import StreamCorrelationResolverPort, WorkflowCatalog, egress_task_queue
from worker.pubsub_publisher import ConnectionBackedCommandMessagePublisher

logger = structlog.get_logger(__name__)

_RESOURCE_CLOSE_TIMEOUT_SECONDS = 10.0


async def _close_resources_safely(
    closers: list[tuple[str, Callable[[], Awaitable[None]]]],
) -> None:
    """Close every resource independently with bounded timeout so one hang never leaks the rest."""
    pending_base_exc: BaseException | None = None
    for resource_name, close_fn in closers:
        try:
            await asyncio.wait_for(close_fn(), timeout=_RESOURCE_CLOSE_TIMEOUT_SECONDS)
        except Exception as exc:  # Shutdown cleanup must close every remaining resource
            logger.exception(
                "worker_resource_close_failed",
                resource=resource_name,
                error=scrub_string_value(str(exc)),
            )
        # Shutdown teardown must finish closing remaining pools before re-raising BaseException.
        except BaseException as exc:
            if pending_base_exc is None:
                pending_base_exc = exc
            logger.exception(
                "worker_resource_close_interrupted",
                resource=resource_name,
                error=scrub_string_value(str(exc)),
            )
    if pending_base_exc is not None:
        raise pending_base_exc


@dataclass
class WorkerDependencies:
    """Lifecycle-managed Layer-1 worker dependencies + composed module bundles."""

    settings: RuntimeSettings
    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    http_client: ResilientHttpClient
    soap_client: SoapMtlsClient
    claim_check_router: ClaimCheckRouter
    gem_repo: DatabaseProviderGlobalEntityMapRepository
    delivery_ledger_repo: DatabaseProviderDeliveryLedgerRepository
    connection_repo: DatabaseProviderConnectionRepository
    secret_provider: SecretProviderPort | None
    sync_run_repo: DatabaseProviderSyncRunRepository
    raw_event_repo: DatabaseProviderRawEventRepository
    oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None
    oauth2_token_manager: DistributedOAuth2TokenManager | None
    delivery_executor: TwoPhaseDeliveryExecutor
    broker_pool: ConnectionBrokerPool
    command_message_publisher: ConnectionBackedCommandMessagePublisher
    notification_http_client: httpx.AsyncClient
    notification_activities: NotificationActivities
    notification_retention_service: NotificationRetentionService
    manifests: tuple[ModuleManifest, ...]
    worker_modules: tuple[WorkerModuleSpec, ...]
    module_bundles: tuple[WorkerModuleBundle, ...]
    workflow_catalog: WorkflowCatalog
    stream_triggers: Mapping[str, StreamTriggerSpec]
    passthrough_modules: tuple[str, ...]
    egress_rate_limits: Mapping[str, float]
    static_egress_slugs: tuple[str, ...] = field(default=())
    mtls_configured: bool = False
    tenancy_bundle: WorkerTenancyBundle | None = None
    db_closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()
    temporal_client_interceptors: tuple[ClientInterceptor, ...] = ()
    temporal_worker_interceptors: tuple[WorkerInterceptor, ...] = ()

    async def _collect_egress_slugs_in_active_scope(self, slugs: set[str]) -> None:
        for bundle in self.module_bundles:
            for slug in await bundle.discover_egress_slugs(self.connection_repo):
                clean = slug.strip().lower()
                if not clean:
                    continue
                try:
                    egress_task_queue(clean)
                except ValueError as exc:
                    logger.exception(
                        "worker_discovered_egress_slug_invalid_skipped",
                        module=bundle.module_name,
                        slug=slug,
                        error=scrub_string_value(str(exc)),
                    )
                    continue
                slugs.add(clean)

    async def discover_egress_slugs(self) -> tuple[str, ...]:
        """Collect validated outbound egress queue slugs across all enabled modules."""
        slugs: set[str] = set(self.static_egress_slugs)
        if self.tenancy_bundle is None:
            await self._collect_egress_slugs_in_active_scope(slugs)
            return tuple(sorted(slugs))
        tenant_ids = await self.tenancy_bundle.list_active_tenant_ids()
        for tenant_id in tenant_ids:
            with self.tenancy_bundle.bound_tenant_scope(tenant_id):
                await self._collect_egress_slugs_in_active_scope(slugs)
        return tuple(sorted(slugs))

    def build_stream_correlation_resolvers(self) -> Mapping[str, StreamCorrelationResolverPort]:
        """Merge IoC correlation resolvers across all enabled modules (fail-closed)."""
        merged: dict[str, StreamCorrelationResolverPort] = {}
        for bundle in self.module_bundles:
            for trigger_name, resolver in bundle.stream_correlation_resolvers.items():
                clean_trigger = trigger_name.strip().lower()
                if not clean_trigger:
                    raise ValueError(
                        f"Module '{bundle.module_name}' registered an empty stream correlation trigger."
                    )
                if clean_trigger in merged:
                    raise ValueError(
                        f"Duplicate stream correlation resolver for trigger '{clean_trigger}'."
                    )
                merged[clean_trigger] = resolver
        return MappingProxyType(merged)

    def all_activity_handlers(self) -> tuple[object, ...]:
        """Return all platform + module activity handlers for declarative tier collection."""
        handlers: list[object] = [self.notification_activities]
        for bundle in self.module_bundles:
            handlers.extend(bundle.activity_handlers)
        return tuple(handlers)

    def build_critical_activity_handlers(self, *, temporal_client: Client) -> tuple[object, ...]:
        """Assemble critical-lane activity handlers backed by the shared DI container."""
        handlers: list[object] = list(self.all_activity_handlers())
        for bundle in self.module_bundles:
            if bundle.build_critical_handlers is not None:
                handlers.extend(bundle.build_critical_handlers(temporal_client))
        return tuple(handlers)

    async def aclose(self) -> None:
        """Close all module bundles and pooled HTTP, Kafka, OAuth2, and PostgreSQL resources."""
        closers: list[tuple[str, Callable[[], Awaitable[None]]]] = [
            (f"module:{bundle.module_name}", bundle.aclose)
            for bundle in reversed(self.module_bundles)
        ]
        closers.append(("command_message_publisher", self.command_message_publisher.aclose))
        if self.oauth2_token_manager is not None:
            closers.append(("oauth2_token_manager", self.oauth2_token_manager.aclose))
        closers.extend(
            (
                ("notification_http_client", self.notification_http_client.aclose),
                ("http_client", self.http_client.aclose),
                *self.db_closers,
            )
        )
        await _close_resources_safely(closers)


def assemble_module_bundles(
    *,
    resolved_modules: Sequence[WorkerModuleSpec],
    runtime_context: RuntimeContext,
    module_bundles: list[WorkerModuleBundle],
) -> tuple[set[str], dict[str, float]]:
    """Build and validate egress slugs, rate limits, and resolvers across all worker modules."""
    merged_static_egress: set[str] = set()
    merged_rate_limits: dict[str, float] = {}
    seen_module_names: set[str] = set()
    seen_resolvers: set[str] = set()
    for mod_spec in resolved_modules:
        clean_mod_name = mod_spec.name
        if clean_mod_name in seen_module_names:
            raise ValueError(f"Duplicate WorkerModuleSpec '{clean_mod_name}'.")
        seen_module_names.add(clean_mod_name)
        bundle = mod_spec.build_bundle(runtime_context)
        try:
            for raw_slug in bundle.static_egress_slugs:
                clean_slug = raw_slug.strip().lower()
                egress_task_queue(clean_slug)
                merged_static_egress.add(clean_slug)
            for slug, rps in bundle.egress_rate_limits.items():
                clean_slug = slug.strip().lower()
                egress_task_queue(clean_slug)
                if (
                    isinstance(rps, bool)
                    or not isinstance(rps, int | float)
                    or not math.isfinite(float(rps))
                    or float(rps) <= 0.0
                ):
                    raise ValueError(
                        f"Module '{bundle.module_name}' declared invalid egress rate "
                        f"limit for slug '{clean_slug}': {rps!r}."
                    )
                numeric_rps = float(rps)
                if (
                    clean_slug in merged_rate_limits
                    and merged_rate_limits[clean_slug] != numeric_rps
                ):
                    raise ValueError(
                        f"Conflicting egress rate limit for slug '{clean_slug}' across modules."
                    )
                merged_rate_limits[clean_slug] = numeric_rps
            for trigger_name in bundle.stream_correlation_resolvers:
                clean_trigger = trigger_name.strip().lower()
                if not clean_trigger:
                    raise ValueError(
                        f"Module '{bundle.module_name}' registered an empty stream correlation trigger."
                    )
                if clean_trigger in seen_resolvers:
                    raise ValueError(
                        f"Duplicate stream correlation resolver for trigger '{clean_trigger}'."
                    )
                seen_resolvers.add(clean_trigger)
        except BaseException:
            module_bundles.append(bundle)
            raise
        module_bundles.append(bundle)
    return merged_static_egress, merged_rate_limits


__all__ = ["WorkerDependencies", "_close_resources_safely", "assemble_module_bundles"]
