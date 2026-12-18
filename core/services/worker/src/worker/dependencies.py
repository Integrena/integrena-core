"""Composition root DI assembly for worker adapters, connector registries, and module bundles."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import MappingProxyType

import httpx

from audit import DatabaseProviderRawEventRepository
from config import RuntimeEnvironment, RuntimeSettings, TenancyMode
from connections import (
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
)
from connectors import build_builtin_manifest_registry
from connectors.runtime import ConnectorClientRegistry
from database import DatabaseProvider, SessionProviderPort
from delivery_ledger import (
    DatabaseProviderDeliveryLedgerRepository,
    TwoPhaseDeliveryExecutor,
)
from entity_map import DatabaseProviderGlobalEntityMapRepository
from http_client import (
    DistributedOAuth2TokenManager,
    ResilientHttpClient,
    SoapMtlsClient,
    resolve_mtls_config_from_dir,
)
from notification import (
    CompileNotificationUseCase,
    DeliverNotificationChannelUseCase,
    Jinja2TemplateRenderer,
    NotificationActivities,
    NotificationRetentionService,
    SqlAlchemyNotificationUnitOfWork,
    build_default_channel_strategies,
)
from policies import DatabaseProviderPolicyRepository
from pubsub import ConnectionBrokerPool, KafkaBrokerPlugin
from runtime import ModuleManifest, load_module_manifests, load_tenancy_manifest
from runtime.worker import (
    RuntimeContext,
    WorkerModuleBundle,
    WorkerModuleSpec,
    WorkerTenancyBundle,
    WorkerTenancyContext,
    resolve_worker_modules,
    resolve_worker_tenancy_bundle,
)
from secret_store import MountedSecretsProvider, SecretProviderPort
from security import SsrfPolicy, resolve_token_cipher
from security.http_ssrf import build_ssrf_pinned_http_client
from storage.adapters import ObstoreObjectStorage
from storage.claim_check import ClaimCheckRouter
from storage.ports import ObjectStoragePort
from worker._identity import unique_runtime_identity
from worker.catalog import (
    build_cell_passthrough_modules,
    build_cell_stream_triggers,
    build_cell_workflow_catalog,
)
from worker.config_validation import (
    build_temporal_connection_config,
    resolve_mtls_dir,
    validate_worker_startup_config,
)
from worker.container import WorkerDependencies, _close_resources_safely, assemble_module_bundles
from worker.pubsub_auth import _DistributedOAuth2KafkaTokenProvider, build_kafka_security_config
from worker.pubsub_publisher import ConnectionBackedCommandMessagePublisher


async def build_worker_dependencies(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
    manifests: Sequence[ModuleManifest] | None = None,
    worker_modules: Sequence[WorkerModuleSpec] | None = None,
) -> WorkerDependencies:
    """Assemble production Layer-1 worker adapters and enabled WorkerModuleSpec bundles."""
    is_local = settings.env is RuntimeEnvironment.LOCAL

    mtls_dir = resolve_mtls_dir(settings, environ)
    mtls_config = resolve_mtls_config_from_dir(mtls_dir)
    resolved_manifests = (
        tuple(manifests)
        if manifests is not None
        else (() if worker_modules is not None else load_module_manifests(settings.enabled_modules))
    )
    resolved_modules = (
        tuple(worker_modules)
        if worker_modules is not None
        else resolve_worker_modules(resolved_manifests)
    )
    for mod_spec in resolved_modules:
        if mod_spec.validate_startup_config is not None:
            mod_spec.validate_startup_config(settings, environ)

    workflow_catalog = build_cell_workflow_catalog(resolved_modules)
    stream_triggers = build_cell_stream_triggers(resolved_manifests, workflow_catalog)
    passthrough_modules = build_cell_passthrough_modules(resolved_manifests)

    base_object_storage: ObjectStoragePort = ObstoreObjectStorage.from_cell_config(
        scheme=settings.object_store_scheme.value,
        endpoint=settings.object_store_endpoint,
        bucket=settings.object_store_bucket,
        access_key=settings.object_store_access_key,
        secret_key=settings.object_store_secret_key,
        allow_http=settings.object_store_allow_http,
        region=settings.object_store_region,
    )
    base_secret_provider: SecretProviderPort | None = (
        MountedSecretsProvider(settings.secrets_dir)
        if settings.secrets_dir is not None and settings.secrets_dir.is_dir()
        else None
    )

    tenancy_bundle: WorkerTenancyBundle | None = None
    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    secret_provider: SecretProviderPort | None
    db_closers: tuple[tuple[str, Callable[[], Awaitable[None]]], ...]

    if settings.tenancy_mode is TenancyMode.MULTI_TENANT:
        tenancy_manifest = load_tenancy_manifest()
        tenancy_bundle = resolve_worker_tenancy_bundle(
            tenancy_manifest,
            WorkerTenancyContext(
                settings=settings,
                base_object_storage=base_object_storage,
                base_secret_provider=base_secret_provider,
            ),
        )
        db_provider = tenancy_bundle.db_provider
        object_storage = tenancy_bundle.object_storage
        secret_provider = tenancy_bundle.secret_provider
        db_closers = tenancy_bundle.closers
        merged_passthrough = list(passthrough_modules)
        for mod_path in tenancy_bundle.passthrough_modules:
            if mod_path not in merged_passthrough:
                merged_passthrough.append(mod_path)
        passthrough_modules = tuple(merged_passthrough)
    else:
        raw_db_provider = DatabaseProvider.from_url(
            settings.database_url,
            statement_cache_size=settings.db_statement_cache_size,
        )
        db_provider = raw_db_provider
        object_storage = base_object_storage
        secret_provider = base_secret_provider
        db_closers = (("db_provider", raw_db_provider.close),)

    http_client: ResilientHttpClient | None = None
    oauth2_token_manager: DistributedOAuth2TokenManager | None = None
    command_message_publisher: ConnectionBackedCommandMessagePublisher | None = None
    notification_http_client: httpx.AsyncClient | None = None
    module_bundles: list[WorkerModuleBundle] = []
    current_bundle: WorkerModuleBundle | None = None
    try:
        ssrf_policy = SsrfPolicy.from_cell_config(
            allow_http=is_local,
            allow_loopback=is_local,
            allow_private_ips=settings.egress_allow_private_ips,
            allowed_hosts=settings.egress_allowed_hosts,
            allowed_cidrs=settings.egress_allowed_cidrs,
        )
        http_client = ResilientHttpClient(ssrf_policy=ssrf_policy, mtls_config=mtls_config)
        soap_client = SoapMtlsClient(http_client=http_client)
        claim_check_router = ClaimCheckRouter(object_storage)

        gem_repo = DatabaseProviderGlobalEntityMapRepository(db_provider)
        delivery_ledger_repo = DatabaseProviderDeliveryLedgerRepository(db_provider)
        connection_repo = DatabaseProviderConnectionRepository(db_provider)
        policy_repo = DatabaseProviderPolicyRepository(db_provider)
        sync_run_repo = DatabaseProviderSyncRunRepository(db_provider)
        raw_event_repo = DatabaseProviderRawEventRepository(db_provider)
        token_cipher = resolve_token_cipher(secret_lookup=base_secret_provider, environ=environ)
        oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None = None
        if token_cipher is not None:
            oauth2_token_store = DatabaseProviderOAuth2TokenRepository(
                db_provider, cipher=token_cipher
            )
            oauth2_token_manager = DistributedOAuth2TokenManager.create(
                token_store=oauth2_token_store,
                ssrf_policy=ssrf_policy,
            )
        delivery_executor = TwoPhaseDeliveryExecutor(
            delivery_ledger_repo,
            audit_storage=object_storage,
        )
        kafka_plugin = KafkaBrokerPlugin(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            security=build_kafka_security_config(settings, environ=environ),
            client_id=unique_runtime_identity(f"{settings.instance_id}-worker-cmd-publisher"),
        )
        broker_pool = ConnectionBrokerPool(ssrf_policy=ssrf_policy)
        command_message_publisher = ConnectionBackedCommandMessagePublisher(
            default_publisher=kafka_plugin.build_publisher(),
            default_publisher_factory=kafka_plugin.build_publisher,
            broker_pool=broker_pool,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_dir=mtls_dir,
            allow_plaintext_brokers=is_local,
        )
        connector_registry = ConnectorClientRegistry(
            manifest_registry=build_builtin_manifest_registry(),
            connection_repo=connection_repo,
            http_client=http_client,
            delivery_executor=delivery_executor,
            soap_client=soap_client,
            claim_check_router=claim_check_router,
            gem_repo=gem_repo,
            message_publisher=command_message_publisher,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_configured=mtls_config is not None,
        )
        runtime_context = RuntimeContext(
            settings=settings,
            db_provider=db_provider,
            object_storage=object_storage,
            claim_check_router=claim_check_router,
            http_client=http_client,
            soap_client=soap_client,
            connection_repo=connection_repo,
            sync_run_repo=sync_run_repo,
            raw_event_repo=raw_event_repo,
            delivery_ledger_repo=delivery_ledger_repo,
            delivery_executor=delivery_executor,
            gem_repo=gem_repo,
            message_publisher=command_message_publisher,
            connectors=connector_registry,
            policy_repo=policy_repo,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            environ=environ,
            mtls_configured=mtls_config is not None,
        )

        merged_static_egress, merged_rate_limits = assemble_module_bundles(
            resolved_modules=resolved_modules,
            runtime_context=runtime_context,
            module_bundles=module_bundles,
        )

        notification_http_client = build_ssrf_pinned_http_client(
            ssrf_policy=ssrf_policy,
            timeout_seconds=10.0,
        )
        notification_renderer = Jinja2TemplateRenderer()

        def _make_notification_uow() -> SqlAlchemyNotificationUnitOfWork:
            return SqlAlchemyNotificationUnitOfWork(db_provider)

        notification_activities = NotificationActivities(
            compile_use_case=CompileNotificationUseCase(
                uow_factory=_make_notification_uow,
                renderer=notification_renderer,
            ),
            deliver_use_case=DeliverNotificationChannelUseCase(
                uow_factory=_make_notification_uow,
                strategies=build_default_channel_strategies(
                    secret_provider=secret_provider,
                    ssrf_policy=ssrf_policy,
                    http_client=notification_http_client,
                ),
                text_scrubber=notification_renderer.scrub_text,
            ),
        )
        notification_retention_service = NotificationRetentionService(
            uow_factory=_make_notification_uow,
        )
    except BaseException:
        teardown: list[tuple[str, Callable[[], Awaitable[None]]]] = []
        if notification_http_client is not None:
            teardown.append(("notification_http_client", notification_http_client.aclose))
        if current_bundle is not None:
            teardown.append((f"module:{current_bundle.module_name}", current_bundle.aclose))
        for built_bundle in reversed(module_bundles):
            teardown.append((f"module:{built_bundle.module_name}", built_bundle.aclose))
        if command_message_publisher is not None:
            teardown.append(("command_message_publisher", command_message_publisher.aclose))
        if oauth2_token_manager is not None:
            teardown.append(("oauth2_token_manager", oauth2_token_manager.aclose))
        if http_client is not None:
            teardown.append(("http_client", http_client.aclose))
        teardown.extend(db_closers)
        await _close_resources_safely(teardown)
        raise

    return WorkerDependencies(
        settings=settings,
        db_provider=db_provider,
        object_storage=object_storage,
        http_client=http_client,
        soap_client=soap_client,
        claim_check_router=claim_check_router,
        gem_repo=gem_repo,
        delivery_ledger_repo=delivery_ledger_repo,
        connection_repo=connection_repo,
        secret_provider=secret_provider,
        sync_run_repo=sync_run_repo,
        raw_event_repo=raw_event_repo,
        oauth2_token_store=oauth2_token_store,
        oauth2_token_manager=oauth2_token_manager,
        delivery_executor=delivery_executor,
        broker_pool=broker_pool,
        command_message_publisher=command_message_publisher,
        notification_http_client=notification_http_client,
        notification_activities=notification_activities,
        notification_retention_service=notification_retention_service,
        manifests=resolved_manifests,
        worker_modules=resolved_modules,
        module_bundles=tuple(module_bundles),
        workflow_catalog=workflow_catalog,
        stream_triggers=stream_triggers,
        passthrough_modules=passthrough_modules,
        egress_rate_limits=MappingProxyType(merged_rate_limits),
        static_egress_slugs=tuple(sorted(merged_static_egress)),
        mtls_configured=mtls_config is not None,
        tenancy_bundle=tenancy_bundle,
        db_closers=db_closers,
        temporal_client_interceptors=(
            tenancy_bundle.temporal_client_interceptors if tenancy_bundle is not None else ()
        ),
        temporal_worker_interceptors=(
            tenancy_bundle.temporal_worker_interceptors if tenancy_bundle is not None else ()
        ),
    )


__all__ = [
    "ConnectionBackedCommandMessagePublisher",
    "WorkerDependencies",
    "_DistributedOAuth2KafkaTokenProvider",
    "build_kafka_security_config",
    "build_temporal_connection_config",
    "build_worker_dependencies",
    "validate_worker_startup_config",
]
