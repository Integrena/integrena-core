"""Container-isolated Worker Solution Plugin Protocol, platform context, and entry-point loader."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType, ModuleType
from typing import Protocol, runtime_checkable

from temporalio.client import Client

from audit import RawEventAuditRepositoryPort
from config import RuntimeSettings
from connections import (
    ConnectionRepositoryPort,
    JsonMessagePublisherPort,
    SyncRunRepositoryPort,
)
from database import SessionProviderPort
from delivery_ledger import DeliveryExecutorPort, DeliveryLedgerRepositoryPort
from entity_map import GlobalEntityMapRepositoryPort
from http_client import HttpClientPort, OAuth2TokenManagerPort, SoapClientPort
from plugins.loader import (
    WORKER_PLUGIN_ENTRY_POINT_GROUP,
    EntryPointPort,
    load_entry_point_factories,
)
from secret_store import SecretProviderPort
from storage import ClaimCheckPort, ObjectStoragePort
from temporal import StreamCorrelationResolverPort

_EMPTY_RATE_LIMITS: Mapping[str, float] = MappingProxyType({})
_EMPTY_RESOLVERS: Mapping[str, StreamCorrelationResolverPort] = MappingProxyType({})


@dataclass(frozen=True)
class WorkerPlatformContext:
    """Protocol-typed Layer-1 platform services injected into WorkerSolutionPlugin builders.

    Exposes zero vendor SDKs or broker client libraries (e.g. zero ``pubsub`` imports) so
    ``platform/plugins`` remains cleanly installable in both API and worker containers.
    """

    settings: RuntimeSettings
    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    claim_check_router: ClaimCheckPort
    http_client: HttpClientPort
    soap_client: SoapClientPort
    connection_repo: ConnectionRepositoryPort
    sync_run_repo: SyncRunRepositoryPort
    raw_event_repo: RawEventAuditRepositoryPort
    delivery_ledger_repo: DeliveryLedgerRepositoryPort
    delivery_executor: DeliveryExecutorPort
    gem_repo: GlobalEntityMapRepositoryPort
    message_publisher: JsonMessagePublisherPort
    secret_provider: SecretProviderPort | None = None
    oauth2_token_manager: OAuth2TokenManagerPort | None = None
    environ: Mapping[str, str] | None = None
    mtls_configured: bool = False


@dataclass(frozen=True)
class WorkerPluginBundle:
    """Lifecycle-managed activity handlers, egress metadata, and resolvers for one solution."""

    plugin_name: str
    activity_handlers: tuple[object, ...] = ()
    build_critical_handlers: Callable[[Client], tuple[object, ...]] | None = None
    static_egress_slugs: tuple[str, ...] = ()
    egress_rate_limits: Mapping[str, float] = field(default_factory=lambda: _EMPTY_RATE_LIMITS)
    discover_egress_slugs_fn: (
        Callable[[ConnectionRepositoryPort], Awaitable[tuple[str, ...]]] | None
    ) = None
    stream_correlation_resolvers: Mapping[str, StreamCorrelationResolverPort] = field(
        default_factory=lambda: _EMPTY_RESOLVERS
    )
    close_fn: Callable[[], Awaitable[None]] | None = None

    async def discover_egress_slugs(
        self, connection_repo: ConnectionRepositoryPort
    ) -> tuple[str, ...]:
        if self.discover_egress_slugs_fn is None:
            return ()
        return await self.discover_egress_slugs_fn(connection_repo)

    async def aclose(self) -> None:
        if self.close_fn is not None:
            await self.close_fn()


@runtime_checkable
class WorkerSolutionPlugin(Protocol):
    """Vertical solution plugin loaded by Temporal worker & stream-bridge containers."""

    @property
    def name(self) -> str: ...

    def validate_startup_config(
        self,
        settings: RuntimeSettings,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> None: ...

    def workflow_modules(self) -> tuple[ModuleType, ...]: ...

    def passthrough_modules(self) -> tuple[str, ...]: ...

    def build_worker_bundle(self, context: WorkerPlatformContext) -> WorkerPluginBundle: ...


def load_worker_plugins(
    enabled_solutions: Sequence[str],
    *,
    entry_points_fn: Callable[[str], Sequence[EntryPointPort]] | None = None,
) -> tuple[WorkerSolutionPlugin, ...]:
    """Instantiate all requested worker solution plugins via PEP 621 entry points."""
    factories = load_entry_point_factories(
        WORKER_PLUGIN_ENTRY_POINT_GROUP,
        enabled_solutions,
        entry_points_fn=entry_points_fn,
    )
    loaded: list[WorkerSolutionPlugin] = []
    for requested_name, factory in factories:
        plugin = factory()
        if not isinstance(plugin, WorkerSolutionPlugin):
            raise TypeError(
                f"Worker plugin entry point '{requested_name}' returned {type(plugin).__name__}, "
                "which does not satisfy WorkerSolutionPlugin."
            )
        if plugin.name.strip().lower() != requested_name:
            raise ValueError(
                f"Worker plugin entry point '{requested_name}' declared mismatched name "
                f"'{plugin.name}'."
            )
        loaded.append(plugin)
    return tuple(loaded)
