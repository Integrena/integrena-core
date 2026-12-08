"""Pure HTTP FastAPI Energy Operations Cockpit API (zero background worker loops)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from api.adapters import (
    DatabaseProviderReplayLedgerAdapter,
    DeclarativeConnectionHealthAdapter,
    DeclarativePipelineCatalogAdapter,
    ParquetQuarantineQueryAdapter,
    SqlAlchemyOpsStore,
    build_object_storage_from_settings,
    load_cell_authz_directory,
)
from api.auth import LocalPdpAuthzRuntime
from api.ports import ApiRuntime
from api.routers import ALL_ROUTERS
from authz import (
    HybridLocalAuthorizationEngine,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    OidcJwksTokenVerifierAdapter,
    OidcTokenVerifierOptions,
    TrustedIssuerDTO,
)
from config import CellEnvironment, CellSettings
from database import DatabaseError, DatabaseProvider
from replay import UniversalReplayCoordinator
from security import SsrfPolicy

logger = structlog.get_logger(__name__)


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(SQLAlchemyError)
    async def _handle_sqlalchemy_error(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        logger.exception("ops_api_sqlalchemy_error", path=request.url.path, error=str(exc))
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
        logger.exception("ops_api_database_error", path=request.url.path, error=str(exc))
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
        logger.exception("ops_api_timeout_error", path=request.url.path, error=str(exc))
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
) -> FastAPI:
    """Build the pure HTTP Energy Operations Cockpit FastAPI application.

    Strict API/Worker Decoupling: zero background pollers, queue consumers, or Temporal
    worker loops are ever started in FastAPI lifespan. Protected /api/v1/* endpoints fail
    closed with HTTP 503 when ``runtime`` or ``runtime.authz_runtime`` is not wired.
    """
    resolved = settings or CellSettings.from_env()

    app = FastAPI(
        title="Integrena Energy Operations Cockpit API",
        version="0.1.0",
    )
    app.state.settings = resolved
    app.state.runtime = runtime if runtime is not None else ApiRuntime(authz_runtime=None)
    _register_exception_handlers(app)

    for router in ALL_ROUTERS:
        app.include_router(router)

    return app


def create_production_app(settings: CellSettings | None = None) -> FastAPI:
    """Production Composition Root wiring pure HTTP clients, DB pool, and Local PDP via lifespan.

    Zero background loops or worker threads are started: lifespan solely initializes and
    cleanly closes connection pools (PostgreSQL + IP-pinned OIDC JWKS client) and attaches
    all operational adapters strictly from typed ``CellSettings``.
    """
    resolved = settings or CellSettings.from_env()

    @contextlib.asynccontextmanager
    async def _lifespan(application: FastAPI) -> AsyncIterator[None]:
        is_local = resolved.env is CellEnvironment.LOCAL
        cell_org_unit_id = resolved.cell_org_unit_id
        db_provider: DatabaseProvider | None = None
        token_verifier: OidcJwksTokenVerifierAdapter | None = None
        try:
            db_provider = DatabaseProvider.from_url(resolved.database_url)
            ops_store = SqlAlchemyOpsStore(db_provider=db_provider)
            object_storage = build_object_storage_from_settings(resolved)
            quarantine_query = ParquetQuarantineQueryAdapter(object_storage=object_storage)
            replay_coordinator = UniversalReplayCoordinator(
                DatabaseProviderReplayLedgerAdapter(db_provider=db_provider)
            )
            pipeline_catalog = DeclarativePipelineCatalogAdapter(ops_store=ops_store)
            connection_health = DeclarativeConnectionHealthAdapter(
                allowed_cert_root=resolved.secrets_dir,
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
                replay_coordinator=replay_coordinator,
                pipeline_catalog=pipeline_catalog,
                connection_health=connection_health,
                trusted_proxy_cidrs=resolved.trusted_proxy_cidrs,
                cell_org_unit_id=cell_org_unit_id,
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
            if token_verifier is not None:
                await token_verifier.aclose()
            if db_provider is not None:
                await db_provider.close()
            logger.info("ops_api_production_runtime_closed", utility_id=resolved.utility_id)

    app = FastAPI(
        title="Integrena Energy Operations Cockpit API",
        version="0.1.0",
        lifespan=_lifespan,
    )
    app.state.settings = resolved
    app.state.runtime = ApiRuntime(authz_runtime=None)
    _register_exception_handlers(app)

    for router in ALL_ROUTERS:
        app.include_router(router)

    return app
