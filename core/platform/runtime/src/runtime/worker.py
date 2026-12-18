"""Worker-container-only RuntimeContext, WorkerModuleSpec, and stream-trigger validation."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType, ModuleType

from temporalio.client import Client
from temporalio.client import Interceptor as ClientInterceptor
from temporalio.worker import Interceptor as WorkerInterceptor

from audit import RawEventAuditRepositoryPort
from config import RuntimeSettings
from connections import (
    ConnectionRepositoryPort,
    JsonMessagePublisherPort,
    SyncRunRepositoryPort,
)
from connectors.contracts import ConnectorClientRegistryPort
from database import SessionProviderPort
from delivery_ledger import DeliveryExecutorPort, DeliveryLedgerRepositoryPort
from entity_map import GlobalEntityMapRepositoryPort
from http_client import HttpClientPort, OAuth2TokenManagerPort, SoapClientPort
from policies import PolicyRepositoryPort
from runtime.loader import resolve_callable_ref
from runtime.manifest import ModuleManifest, StreamTriggerSpec, TenancyManifest
from secret_store import SecretProviderPort
from sftp.ports import SftpTransferPort
from storage.ports import ClaimCheckPort, ObjectStoragePort
from temporal import (
    StreamCorrelationResolverPort,
    WorkflowCatalog,
    WorkflowTenantScopePort,
)

_EMPTY_RATE_LIMITS: Mapping[str, float] = MappingProxyType({})
_EMPTY_RESOLVERS: Mapping[str, StreamCorrelationResolverPort] = MappingProxyType({})


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class RuntimeContext:
    """Protocol-typed Layer-1 platform services & connector registry injected into workers."""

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
    connectors: ConnectorClientRegistryPort | None = None
    policy_repo: PolicyRepositoryPort | None = None
    sftp_transfer: SftpTransferPort | None = None
    secret_provider: SecretProviderPort | None = None
    oauth2_token_manager: OAuth2TokenManagerPort | None = None
    environ: Mapping[str, str] | None = None
    mtls_configured: bool = False
    clock: Callable[[], datetime] = _utc_now


@dataclass(frozen=True)
class WorkerModuleBundle:
    """Lifecycle-managed activity handlers, egress metadata, and resolvers for one module."""

    module_name: str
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
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()

    async def discover_egress_slugs(
        self, connection_repo: ConnectionRepositoryPort
    ) -> tuple[str, ...]:
        if self.discover_egress_slugs_fn is None:
            return ()
        return await self.discover_egress_slugs_fn(connection_repo)

    async def aclose(self) -> None:
        for _, close_fn in reversed(self.closers):
            await close_fn()


@dataclass(frozen=True)
class WorkerModuleSpec:
    """Lazy worker-only registration returned by ``ModuleManifest.worker_module_factory``."""

    name: str
    build_bundle: Callable[[RuntimeContext], WorkerModuleBundle]
    workflow_modules: tuple[ModuleType, ...] = ()
    workflow_classes: tuple[type[object], ...] = ()
    validate_startup_config: Callable[[RuntimeSettings, Mapping[str, str] | None], None] | None = (
        None
    )

    def __post_init__(self) -> None:
        clean = self.name.strip().lower()
        if not clean:
            raise ValueError("WorkerModuleSpec.name must be non-empty.")
        object.__setattr__(self, "name", clean)


def resolve_worker_modules(manifests: Sequence[ModuleManifest]) -> tuple[WorkerModuleSpec, ...]:
    """Lazily resolve ``worker_module_factory`` for each enabled ``ModuleManifest``."""
    resolved: list[WorkerModuleSpec] = []
    for manifest in manifests:
        if manifest.worker_module_factory is None:
            continue
        factory_res = resolve_callable_ref(manifest.worker_module_factory)
        if factory_res.is_err:
            err = factory_res.unwrap_err()
            raise RuntimeError(
                f"Failed to load worker module factory for '{manifest.name}': {err.message}"
            )
        factory = factory_res.unwrap()
        if not callable(factory):
            raise TypeError(
                f"Worker module factory for '{manifest.name}' is not callable "
                f"(got {type(factory).__name__})."
            )
        spec = factory()
        if not isinstance(spec, WorkerModuleSpec):
            raise TypeError(
                f"Worker module factory for '{manifest.name}' returned {type(spec).__name__}, "
                "expected WorkerModuleSpec."
            )
        if spec.name != manifest.name:
            raise ValueError(
                f"Worker module factory for '{manifest.name}' returned mismatched name "
                f"'{spec.name}'."
            )
        resolved.append(spec)
    return tuple(resolved)


def validate_stream_triggers_against_catalog(
    manifests: Sequence[ModuleManifest],
    workflow_catalog: WorkflowCatalog,
) -> Mapping[str, StreamTriggerSpec]:
    """Fail-closed boot validation linking declarative ``StreamTriggerSpec``s to ``WorkflowCatalog``."""
    triggers_by_name: dict[str, StreamTriggerSpec] = {}
    owners: dict[str, str] = {}
    for manifest in manifests:
        for trigger in manifest.stream_triggers:
            if trigger.trigger_name in triggers_by_name:
                raise ValueError(
                    f"Duplicate stream trigger '{trigger.trigger_name}' declared by "
                    f"'{owners[trigger.trigger_name]}' and '{manifest.name}'."
                )
            wf_tier = workflow_catalog.tier_for_workflow_type(trigger.workflow_type_name)
            if wf_tier is None:
                raise ValueError(
                    f"Module '{manifest.name}' stream trigger '{trigger.trigger_name}' targets "
                    f"unregistered workflow '{trigger.workflow_type_name}'."
                )
            if wf_tier is not trigger.task_queue:
                raise ValueError(
                    f"Module '{manifest.name}' stream trigger '{trigger.trigger_name}' targets "
                    f"task_queue '{trigger.task_queue.value}' but workflow "
                    f"'{trigger.workflow_type_name}' is registered on '{wf_tier.value}'."
                )
            triggers_by_name[trigger.trigger_name] = trigger
            owners[trigger.trigger_name] = manifest.name
    return MappingProxyType({k: triggers_by_name[k] for k in sorted(triggers_by_name)})


@dataclass(frozen=True)
class WorkerTenancyContext:
    """Host inputs passed into ``TenancyManifest.worker_tenancy_factory`` at startup."""

    settings: RuntimeSettings
    base_object_storage: ObjectStoragePort
    base_secret_provider: SecretProviderPort | None = None


@dataclass(frozen=True)
class WorkerTenancyBundle:
    """Protocol-typed multi-tenant worker runtime adapters returned by ``integrena.tenancy``."""

    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    workflow_scope: WorkflowTenantScopePort
    bound_tenant_scope: Callable[[str], AbstractContextManager[None]]
    list_active_tenant_ids: Callable[[], Awaitable[tuple[str, ...]]]
    ping: Callable[[], Awaitable[bool]]
    secret_provider: SecretProviderPort | None = None
    temporal_client_interceptors: tuple[ClientInterceptor, ...] = ()
    temporal_worker_interceptors: tuple[WorkerInterceptor, ...] = ()
    passthrough_modules: tuple[str, ...] = ()
    closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()


def resolve_worker_tenancy_bundle(
    manifest: TenancyManifest,
    context: WorkerTenancyContext,
) -> WorkerTenancyBundle:
    """Resolve and invoke ``TenancyManifest.worker_tenancy_factory`` (fail-closed)."""
    if manifest.worker_tenancy_factory is None:
        raise ValueError(
            f"TenancyManifest '{manifest.name}' does not define a worker_tenancy_factory."
        )
    factory_res = resolve_callable_ref(manifest.worker_tenancy_factory)
    if factory_res.is_err:
        err = factory_res.unwrap_err()
        raise RuntimeError(
            f"Failed to load worker tenancy factory for '{manifest.name}': {err.message}"
        )
    factory = factory_res.unwrap()
    if not callable(factory):
        raise TypeError(
            f"Worker tenancy factory for '{manifest.name}' is not callable "
            f"(got {type(factory).__name__})."
        )
    bundle = factory(context)
    if not isinstance(bundle, WorkerTenancyBundle):
        raise TypeError(
            f"Worker tenancy factory for '{manifest.name}' returned {type(bundle).__name__}, "
            "expected WorkerTenancyBundle."
        )
    return bundle


__all__ = [
    "RuntimeContext",
    "WorkerModuleBundle",
    "WorkerModuleSpec",
    "WorkerTenancyBundle",
    "WorkerTenancyContext",
    "resolve_worker_modules",
    "resolve_worker_tenancy_bundle",
    "validate_stream_triggers_against_catalog",
]
