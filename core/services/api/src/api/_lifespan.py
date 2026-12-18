"""Production FastAPI lifespan builder with incremental plugin closers and bounded teardown."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable

import structlog
from fastapi import FastAPI

from api._lifespan_authz import build_authz_runtime, resolve_startup_tenancy
from api.adapters import (
    DatabaseProviderReplayLedgerAdapter,
    DeclarativePipelineCatalogAdapter,
    RepositoryConnectionHealthAdapter,
    SqlAlchemyPlatformOpsStore,
    TemporalOpsAdapter,
    build_object_storage_from_settings,
)
from api.ports import ApiRuntime
from audit import DatabaseProviderRawEventRepository
from authz import OidcJwksTokenVerifierAdapter
from config import RuntimeEnvironment, RuntimeSettings
from connections import (
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
    GenericRestDiscoveryConnector,
)
from database import DatabaseProvider, SessionProviderPort
from http_api import ApiTenancyBundle
from http_client import (
    DistributedOAuth2TokenManager,
    ResilientHttpClient,
    resolve_mtls_config_from_dir,
)
from notification import (
    NotificationAdminService,
    NotificationInboxService,
    NotificationPreferenceService,
    SqlAlchemyNotificationUnitOfWork,
    TemporalNotificationDispatchTrigger,
)
from policies import DatabaseProviderPolicyRepository
from replay import UniversalReplayCoordinator
from runtime.api import (
    ApiHostContext,
    ApiModuleExtensions,
    ApiModuleSpec,
    compose_api_module_extensions,
)
from runtime.catalog import ApiModuleCatalog
from security import SsrfPolicy
from storage import ObjectStoragePort
from temporal import TemporalConnectionConfig
from webhooks import DatabaseProviderWebhookEndpointRepository

logger = structlog.get_logger(__name__)

_RESOURCE_CLOSE_TIMEOUT_SECONDS = 10.0


def build_production_lifespan(
    *,
    resolved: RuntimeSettings,
    resolved_api_modules: tuple[ApiModuleSpec, ...],
    module_catalog: ApiModuleCatalog,
) -> Callable[[FastAPI], contextlib.AbstractAsyncContextManager[None]]:
    """Build the FastAPI lifespan manager with LIFO module teardown and bounded timeouts."""

    @contextlib.asynccontextmanager
    async def _lifespan(application: FastAPI) -> AsyncIterator[None]:
        is_local = resolved.env is RuntimeEnvironment.LOCAL
        cell_org_unit_id = resolved.cell_org_unit_id
        raw_db_provider: DatabaseProvider | None = None
        db_provider: SessionProviderPort | None = None
        tenancy_bundle: ApiTenancyBundle | None = None
        token_verifier: OidcJwksTokenVerifierAdapter | None = None
        temporal_ops: TemporalOpsAdapter | None = None
        discovery_http_client: ResilientHttpClient | None = None
        oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None = None
        oauth2_token_manager: DistributedOAuth2TokenManager | None = None
        registered_plugin_closers: list[tuple[str, Callable[[], Awaitable[None]]]] = []
        try:
            if not is_local and resolved.authz_manifest_path is None:
                logger.error(
                    "ops_api_missing_authz_manifest_non_local",
                    env=resolved.env.value,
                    instance_id=resolved.instance_id,
                )
                raise RuntimeError(
                    "INTEGRENA_AUTHZ_MANIFEST_PATH is required in non-local environments."
                )

            base_object_storage: ObjectStoragePort = build_object_storage_from_settings(resolved)
            (
                tenancy_bundle,
                token_cipher,
                base_secret_provider,
                base_directory,
                policy_rules,
            ) = resolve_startup_tenancy(
                resolved=resolved,
                base_object_storage=base_object_storage,
                registered_plugin_closers=registered_plugin_closers,
            )
            if tenancy_bundle is not None:
                db_provider = tenancy_bundle.db_provider
                object_storage = tenancy_bundle.object_storage
                secret_provider = tenancy_bundle.secret_provider
                directory = tenancy_bundle.authz_directory
            else:
                raw_db_provider = DatabaseProvider.from_url(
                    resolved.database_url,
                    statement_cache_size=resolved.db_statement_cache_size,
                )
                db_provider = raw_db_provider
                object_storage = base_object_storage
                secret_provider = base_secret_provider
                directory = base_directory

            platform_ops_store = SqlAlchemyPlatformOpsStore(db_provider=db_provider)
            connection_repo = DatabaseProviderConnectionRepository(db_provider=db_provider)
            sync_run_repo = DatabaseProviderSyncRunRepository(db_provider=db_provider)
            raw_event_repo = DatabaseProviderRawEventRepository(db_provider=db_provider)
            webhook_endpoint_repo = DatabaseProviderWebhookEndpointRepository(
                db_provider=db_provider
            )
            policy_repo = DatabaseProviderPolicyRepository(db_provider=db_provider)
            policy_registry = module_catalog.policy_type_registry
            ssrf_policy = SsrfPolicy.from_cell_config(
                allow_http=is_local,
                allow_loopback=is_local,
                allow_private_ips=resolved.egress_allow_private_ips,
                allowed_hosts=resolved.egress_allowed_hosts,
                allowed_cidrs=resolved.egress_allowed_cidrs,
            )
            mtls_config = resolve_mtls_config_from_dir(resolved.mtls_dir)
            discovery_http_client = ResilientHttpClient(
                ssrf_policy=ssrf_policy,
                timeout_seconds=10.0,
                mtls_config=mtls_config,
            )
            discovery_connector = GenericRestDiscoveryConnector(
                discovery_http_client,
                catalog=module_catalog.discovery_catalog,
            )
            if token_cipher is not None:
                oauth2_db = (
                    tenancy_bundle.oauth2_db_provider
                    if tenancy_bundle is not None and tenancy_bundle.oauth2_db_provider is not None
                    else db_provider
                )
                oauth2_token_store = DatabaseProviderOAuth2TokenRepository(
                    db_provider=oauth2_db,
                    cipher=token_cipher,
                )
                oauth2_token_manager = DistributedOAuth2TokenManager.create(
                    token_store=oauth2_token_store,
                    ssrf_policy=ssrf_policy,
                )
            temporal_ops = TemporalOpsAdapter(
                connection_config=TemporalConnectionConfig(
                    target_host=resolved.temporal_address,
                    namespace=resolved.temporal_namespace,
                    identity=f"{resolved.instance_id}-ops-api",
                ),
                replay_workflow_name=module_catalog.default_replay_workflow_name,
                connection_entity_sync_workflow_name=(
                    module_catalog.default_connection_sync_workflow_name
                ),
                workflow_scope=tenancy_bundle.workflow_scope
                if tenancy_bundle is not None
                else None,
                client_interceptors=(
                    tenancy_bundle.temporal_client_interceptors
                    if tenancy_bundle is not None
                    else ()
                ),
            )
            resolved_db = db_provider

            def _make_notification_uow() -> SqlAlchemyNotificationUnitOfWork:
                return SqlAlchemyNotificationUnitOfWork(resolved_db)

            notification_trigger = TemporalNotificationDispatchTrigger(
                client_resolver=temporal_ops.resolve_client,
                workflow_scope=tenancy_bundle.workflow_scope
                if tenancy_bundle is not None
                else None,
            )
            notification_inbox = NotificationInboxService(uow_factory=_make_notification_uow)
            notification_admin = NotificationAdminService(
                uow_factory=_make_notification_uow,
                dispatcher=notification_trigger,
            )
            notification_prefs = NotificationPreferenceService(uow_factory=_make_notification_uow)
            module_ctx = ApiHostContext(
                settings=resolved,
                db_provider=db_provider,
                platform_ops_store=platform_ops_store,
                object_storage=object_storage,
                workflow_query=temporal_ops,
                workflow_ops=temporal_ops,
                replay_dispatcher=temporal_ops,
                ingress_dispatcher=temporal_ops,
                connection_repo=connection_repo,
                raw_event_repo=raw_event_repo,
                policy_repo=policy_repo,
            )
            built_extensions: list[tuple[str, ApiModuleExtensions]] = []
            for module_spec in resolved_api_modules:
                if module_spec.build_extensions is None:
                    continue
                ext = module_spec.build_extensions(module_ctx)
                registered_plugin_closers.extend(ext.closers)
                built_extensions.append((module_spec.name, ext))
            module_extensions = compose_api_module_extensions(built_extensions)

            replay_coordinator = UniversalReplayCoordinator(
                DatabaseProviderReplayLedgerAdapter(db_provider=db_provider)
            )
            for mod_processor in module_extensions.replay_processors:
                replay_coordinator.register_processor(mod_processor)
            pipeline_catalog = DeclarativePipelineCatalogAdapter(
                specs=module_catalog.pipeline_specs,
                metrics_provider=module_extensions.pipeline_metrics_provider,
            )
            connection_health = RepositoryConnectionHealthAdapter(
                connection_repo=connection_repo,
                allowed_cert_root=resolved.mtls_dir,
            )

            token_verifier, authz_runtime = build_authz_runtime(
                resolved=resolved,
                is_local=is_local,
                module_catalog=module_catalog,
                directory=directory,
                policy_rules=policy_rules,
                tenancy_bundle=tenancy_bundle,
            )
            application.state.api_host = ApiRuntime(
                authz_runtime=authz_runtime,
                readiness_probe=(
                    tenancy_bundle.readiness_probe if tenancy_bundle is not None else None
                ),
                tenant_context_binder=(
                    tenancy_bundle.tenant_context_binder if tenancy_bundle is not None else None
                ),
                platform_ops_store=platform_ops_store,
                object_storage=object_storage,
                replay_coordinator=replay_coordinator,
                workflow_query=temporal_ops,
                workflow_ops=temporal_ops,
                notification_inbox=notification_inbox,
                notification_admin=notification_admin,
                notification_prefs=notification_prefs,
                pipeline_catalog=pipeline_catalog,
                connection_health=connection_health,
                connection_repo=connection_repo,
                sync_run_repo=sync_run_repo,
                raw_event_repo=raw_event_repo,
                webhook_endpoint_repo=webhook_endpoint_repo,
                webhook_directory=(
                    tenancy_bundle.webhook_directory if tenancy_bundle is not None else None
                ),
                ingress_tenant_binder=(
                    tenancy_bundle.ingress_tenant_binder if tenancy_bundle is not None else None
                ),
                policy_repo=policy_repo,
                policy_registry=policy_registry,
                discovery_connector=discovery_connector,
                sync_orchestrator=temporal_ops,
                ingress_dispatcher=temporal_ops,
                secret_provider=secret_provider,
                oauth2_token_store=oauth2_token_store,
                oauth2_token_manager=oauth2_token_manager,
                mtls_dir=resolved.mtls_dir,
                mtls_configured=mtls_config is not None,
                allow_http_endpoints=is_local,
                ssrf_policy=ssrf_policy,
                trusted_proxy_cidrs=resolved.trusted_proxy_cidrs,
                cell_org_unit_id=cell_org_unit_id,
                module_catalog=module_catalog,
                module_extensions=module_extensions,
            )
            logger.info(
                "ops_api_production_runtime_initialized",
                instance_id=resolved.instance_id,
                env=resolved.env.value,
                cell_org_unit_id=cell_org_unit_id,
            )
            yield
        finally:
            application.state.api_host = ApiRuntime(authz_runtime=None)
            closers: tuple[tuple[str, Callable[[], Awaitable[None]] | None], ...] = (
                *reversed(registered_plugin_closers),
                (
                    "oauth2_token_manager",
                    oauth2_token_manager.aclose if oauth2_token_manager is not None else None,
                ),
                (
                    "discovery_http_client",
                    discovery_http_client.aclose if discovery_http_client is not None else None,
                ),
                ("temporal_ops", temporal_ops.aclose if temporal_ops is not None else None),
                ("token_verifier", token_verifier.aclose if token_verifier is not None else None),
                ("db_provider", raw_db_provider.close if raw_db_provider is not None else None),
            )
            for resource_name, close_fn in closers:
                if close_fn is None:
                    continue
                try:
                    await asyncio.wait_for(close_fn(), timeout=_RESOURCE_CLOSE_TIMEOUT_SECONDS)
                except TimeoutError:
                    logger.error(
                        "ops_api_resource_close_timed_out",
                        resource=resource_name,
                        timeout_seconds=_RESOURCE_CLOSE_TIMEOUT_SECONDS,
                        instance_id=resolved.instance_id,
                    )
                except Exception:
                    logger.exception(
                        "ops_api_resource_close_failed",
                        resource=resource_name,
                        instance_id=resolved.instance_id,
                    )
            logger.info("ops_api_production_runtime_closed", instance_id=resolved.instance_id)

    return _lifespan
