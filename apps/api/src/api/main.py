"""Pure HTTP FastAPI Operations Cockpit API (zero background worker loops)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import replace

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from api.adapters import (
    DatabaseProviderReplayLedgerAdapter,
    DeclarativePipelineCatalogAdapter,
    ParquetQuarantineQueryAdapter,
    ParquetSilverQueryAdapter,
    RepositoryConnectionHealthAdapter,
    SqlAlchemyOpsStore,
    TemporalOpsAdapter,
    build_default_stage_processors,
    build_object_storage_from_settings,
    load_cell_authz_directory,
)
from api.auth import LocalPdpAuthzRuntime
from api.ports import ApiRuntime
from api.routers import ALL_ROUTERS
from audit import DatabaseProviderRawEventRepository
from authz import (
    HybridLocalAuthorizationEngine,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    OidcJwksTokenVerifierAdapter,
    OidcTokenVerifierOptions,
    TrustedIssuerDTO,
)
from config import CellEnvironment, CellSettings
from connections import (
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
    GenericRestDiscoveryConnector,
)
from database import DatabaseError, DatabaseProvider
from energy_store import (
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
)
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
from plugins.api import (
    ApiSolutionPlugin,
    compose_api_plugin_bundle,
    load_api_plugins,
)
from policies import DatabaseProviderPolicyRepository
from replay import UniversalReplayCoordinator
from secret_store import MountedSecretsProvider
from security import SsrfPolicy, resolve_token_cipher, scrub_string_value
from temporal import TemporalConnectionConfig
from webhooks import DatabaseProviderWebhookEndpointRepository

logger = structlog.get_logger(__name__)


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(SQLAlchemyError)
    async def _handle_sqlalchemy_error(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        logger.exception(
            "ops_api_sqlalchemy_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database is temporarily unavailable.",
                    "remediation_hint": "Verify PostgreSQL connectivity and connection pool health.",
                }
            },
        )

    @app.exception_handler(DatabaseError)
    async def _handle_database_error(request: Request, exc: DatabaseError) -> JSONResponse:
        logger.exception(
            "ops_api_database_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database encountered an error.",
                    "remediation_hint": "Verify PostgreSQL connectivity and query health.",
                }
            },
        )

    @app.exception_handler(TimeoutError)
    async def _handle_timeout_error(request: Request, exc: TimeoutError) -> JSONResponse:
        logger.exception(
            "ops_api_timeout_error",
            path=request.url.path,
            error=scrub_string_value(str(exc)),
        )
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "UPSTREAM_TIMEOUT",
                    "message": "Operational backend timed out while serving the request.",
                    "remediation_hint": "Retry the request or inspect PostgreSQL/Temporal/IdP latency.",
                }
            },
        )


def create_app(
    settings: CellSettings | None = None,
    *,
    runtime: ApiRuntime | None = None,
    plugins: Sequence[ApiSolutionPlugin] | None = None,
) -> FastAPI:
    """Build the pure HTTP Operations Cockpit FastAPI application.

    Strict API/Worker Decoupling: zero background pollers, queue consumers, or Temporal
    worker loops are ever started in FastAPI lifespan. Protected /api/v1/* endpoints fail
    closed with HTTP 503 when ``runtime`` or ``runtime.authz_runtime`` is not wired.
    """
    resolved = settings or CellSettings.from_env()
    if runtime is not None and runtime.plugin_bundle is not None:
        if plugins is not None:
            raise ValueError(
                "Cannot pass both 'plugins' and a 'runtime' that already defines 'plugin_bundle'."
            )
        hydrated_runtime = runtime
        plugin_bundle = runtime.plugin_bundle
    else:
        resolved_plugins = (
            tuple(plugins) if plugins is not None else load_api_plugins(resolved.enabled_solutions)
        )
        plugin_bundle = compose_api_plugin_bundle(resolved_plugins)
        if runtime is None:
            hydrated_runtime = ApiRuntime(
                authz_runtime=None,
                plugin_bundle=plugin_bundle,
            )
        else:
            hydrated_runtime = replace(runtime, plugin_bundle=plugin_bundle)

    app = FastAPI(
        title=plugin_bundle.api_title,
        version="0.1.0",
    )
    app.state.settings = resolved
    app.state.runtime = hydrated_runtime
    _register_exception_handlers(app)

    for router in ALL_ROUTERS:
        app.include_router(router)

    return app


def create_production_app(
    settings: CellSettings | None = None,
    *,
    plugins: Sequence[ApiSolutionPlugin] | None = None,
) -> FastAPI:
    """Production Composition Root wiring pure HTTP clients, DB pool, and Local PDP via lifespan.

    Zero background loops or worker threads are started: lifespan solely initializes and
    cleanly closes connection pools (PostgreSQL + IP-pinned OIDC JWKS client) and attaches
    all operational adapters strictly from typed ``CellSettings``.
    """
    resolved = settings or CellSettings.from_env()
    resolved_plugins = (
        tuple(plugins) if plugins is not None else load_api_plugins(resolved.enabled_solutions)
    )
    plugin_bundle = compose_api_plugin_bundle(resolved_plugins)

    @contextlib.asynccontextmanager
    async def _lifespan(application: FastAPI) -> AsyncIterator[None]:
        is_local = resolved.env is CellEnvironment.LOCAL
        cell_org_unit_id = resolved.cell_org_unit_id
        db_provider: DatabaseProvider | None = None
        token_verifier: OidcJwksTokenVerifierAdapter | None = None
        temporal_ops: TemporalOpsAdapter | None = None
        discovery_http_client: ResilientHttpClient | None = None
        oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None = None
        oauth2_token_manager: DistributedOAuth2TokenManager | None = None
        try:
            db_provider = DatabaseProvider.from_url(resolved.database_url)
            ops_store = SqlAlchemyOpsStore(db_provider=db_provider)
            connection_repo = DatabaseProviderConnectionRepository(db_provider=db_provider)
            sync_run_repo = DatabaseProviderSyncRunRepository(db_provider=db_provider)
            raw_event_repo = DatabaseProviderRawEventRepository(db_provider=db_provider)
            webhook_endpoint_repo = DatabaseProviderWebhookEndpointRepository(
                db_provider=db_provider
            )
            policy_repo = DatabaseProviderPolicyRepository(db_provider=db_provider)
            policy_registry = plugin_bundle.policy_type_registry
            disconnect_policy_repo = DatabaseProviderDisconnectPolicyRepository(
                db_provider=db_provider
            )
            device_command_repo = DatabaseProviderDeviceCommandRepository(db_provider=db_provider)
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
                catalog=plugin_bundle.discovery_catalog,
            )
            secret_provider = (
                MountedSecretsProvider(resolved.secrets_dir)
                if resolved.secrets_dir is not None and resolved.secrets_dir.is_dir()
                else None
            )
            token_cipher = resolve_token_cipher(
                secret_lookup=secret_provider,
            )
            if token_cipher is not None:
                oauth2_token_store = DatabaseProviderOAuth2TokenRepository(
                    db_provider=db_provider,
                    cipher=token_cipher,
                )
                oauth2_token_manager = DistributedOAuth2TokenManager.create(
                    token_store=oauth2_token_store,
                    ssrf_policy=ssrf_policy,
                )
            object_storage = build_object_storage_from_settings(resolved)
            quarantine_query = ParquetQuarantineQueryAdapter(object_storage=object_storage)
            silver_query = ParquetSilverQueryAdapter(object_storage=object_storage)
            temporal_ops = TemporalOpsAdapter(
                connection_config=TemporalConnectionConfig(
                    target_host=resolved.temporal_address,
                    namespace=resolved.temporal_namespace,
                    identity=f"{resolved.utility_id}-ops-api",
                ),
                replay_workflow_name=plugin_bundle.default_replay_workflow_name,
                connection_entity_sync_workflow_name=(
                    plugin_bundle.default_connection_sync_workflow_name
                ),
            )
            resolved_db = db_provider

            def _make_notification_uow() -> SqlAlchemyNotificationUnitOfWork:
                return SqlAlchemyNotificationUnitOfWork(resolved_db)

            notification_trigger = TemporalNotificationDispatchTrigger(
                client_resolver=temporal_ops.resolve_client
            )
            notification_inbox = NotificationInboxService(uow_factory=_make_notification_uow)
            notification_admin = NotificationAdminService(
                uow_factory=_make_notification_uow,
                dispatcher=notification_trigger,
            )
            notification_prefs = NotificationPreferenceService(uow_factory=_make_notification_uow)
            replay_coordinator = UniversalReplayCoordinator(
                DatabaseProviderReplayLedgerAdapter(db_provider=db_provider)
            )
            for processor in build_default_stage_processors(
                ops_store=ops_store,
                object_storage=object_storage,
                temporal_ops=temporal_ops,
                workflow_dispatcher=temporal_ops,
            ):
                replay_coordinator.register_processor(processor)
            pipeline_catalog = DeclarativePipelineCatalogAdapter(
                ops_store=ops_store,
                specs=plugin_bundle.pipeline_specs,
            )
            connection_health = RepositoryConnectionHealthAdapter(
                connection_repo=connection_repo,
                allowed_cert_root=resolved.mtls_dir,
            )

            if not is_local and resolved.authz_manifest_path is None:
                logger.error(
                    "ops_api_missing_authz_manifest_non_local",
                    env=resolved.env.value,
                    utility_id=resolved.utility_id,
                )
                raise RuntimeError(
                    "INTEGRENA_AUTHZ_MANIFEST_PATH is required in non-local Utility Cells."
                )

            directory, policy_rules = load_cell_authz_directory(
                manifest_path=resolved.authz_manifest_path,
                cell_org_unit_id=cell_org_unit_id,
                utility_id=resolved.utility_id,
            )
            catalog = InMemoryGlobalAuthzCatalog(
                trusted_issuers=(
                    TrustedIssuerDTO(
                        issuer_url=resolved.oidc_issuer_url,
                        jwks_uri=resolved.oidc_jwks_uri,
                        allowed_audiences=resolved.oidc_allowed_audiences,
                    ),
                ),
                capabilities=plugin_bundle.capability_catalog,
                system_roles=plugin_bundle.role_definitions,
                policy_rules=policy_rules,
            )
            token_verifier = OidcJwksTokenVerifierAdapter(
                catalog=catalog,
                options=OidcTokenVerifierOptions(
                    ssrf_policy=SsrfPolicy(allow_http=is_local, allow_loopback=is_local),
                ),
            )
            pdp_engine = HybridLocalAuthorizationEngine(
                catalog=catalog,
                cache=L1LruPrincipalCache(),
                directory=directory,
                required_root_org_unit_id=cell_org_unit_id,
            )
            authz_runtime = LocalPdpAuthzRuntime(
                token_verifier=token_verifier,
                pdp_engine=pdp_engine,
                default_org_unit_id=cell_org_unit_id,
            )
            application.state.runtime = ApiRuntime(
                authz_runtime=authz_runtime,
                ops_store=ops_store,
                object_storage=object_storage,
                quarantine_query=quarantine_query,
                silver_query=silver_query,
                replay_coordinator=replay_coordinator,
                temporal_ops=temporal_ops,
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
                policy_repo=policy_repo,
                policy_registry=policy_registry,
                disconnect_policy_repo=disconnect_policy_repo,
                device_command_repo=device_command_repo,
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
                plugin_bundle=plugin_bundle,
            )
            logger.info(
                "ops_api_production_runtime_initialized",
                utility_id=resolved.utility_id,
                env=resolved.env.value,
                cell_org_unit_id=cell_org_unit_id,
            )
            yield
        finally:
            application.state.runtime = ApiRuntime(authz_runtime=None)
            closers: tuple[tuple[str, Callable[[], Awaitable[None]] | None], ...] = (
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
                ("db_provider", db_provider.close if db_provider is not None else None),
            )
            for resource_name, close_fn in closers:
                if close_fn is None:
                    continue
                try:
                    await close_fn()
                except Exception:
                    logger.exception(
                        "ops_api_resource_close_failed",
                        resource=resource_name,
                        utility_id=resolved.utility_id,
                    )
            logger.info("ops_api_production_runtime_closed", utility_id=resolved.utility_id)

    app = FastAPI(
        title=plugin_bundle.api_title,
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.state.settings = resolved
    app.state.runtime = ApiRuntime(authz_runtime=None)
    _register_exception_handlers(app)

    for router in ALL_ROUTERS:
        app.include_router(router)

    return app
