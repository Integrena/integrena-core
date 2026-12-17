"""Use case for live endpoint reachability probing and preflight validation."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import structlog

from api.application.connections._probes import (
    ConnectionProbeStrategy,
    ProbeRuntimeContext,
    default_protocol_probe_strategies,
)
from api.application.connections._shared import require_aware_now, store_unavailable, utc_now
from api.application.connections.responses import ConnectionTestResultDto
from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionTestStatus,
    EntityDiscoveryPort,
)
from http_client import OAuth2TokenManagerPort
from secret_store import SecretProviderPort
from security import SsrfPolicy
from seedwork import DomainError, NotFoundError, Result

logger = structlog.get_logger(__name__)


class TestConnectionUseCase:
    """Execute a live probe against a connection's endpoint and persist test status."""

    __test__ = False

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        discovery_connector: EntityDiscoveryPort | None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        allow_http_endpoints: bool = False,
        mtls_dir: Path | None = None,
        mtls_configured: bool = False,
        ssrf_policy: SsrfPolicy | None = None,
        probe_strategies: Mapping[ConnectionProtocol, ConnectionProbeStrategy] | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._probe_ctx = ProbeRuntimeContext(
            discovery_connector=discovery_connector,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            allow_http_endpoints=allow_http_endpoints,
            mtls_dir=mtls_dir,
            mtls_configured=mtls_configured,
            ssrf_policy=ssrf_policy,
        )
        self._probe_strategies = (
            probe_strategies
            if probe_strategies is not None
            else default_protocol_probe_strategies()
        )
        self._clock = clock

    async def _persist_preflight_failure(
        self,
        conn: ConnectionSpec,
        *,
        now: datetime,
        status: ConnectionTestStatus,
    ) -> None:
        if self._repo is None:
            return
        updated = replace(
            conn,
            last_tested_at_utc=now,
            last_test_status=status,
            updated_at_utc=now,
        )
        save_res = await self._repo.save_connection(updated)
        if save_res.is_err:
            logger.error(
                "connection_preflight_status_persist_failed",
                connection_id=conn.id,
                status=status.value,
                error_code=save_res.unwrap_err().code,
            )

    async def execute(self, connection_id: str) -> Result[ConnectionTestResultDto, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        conn = await self._repo.get_by_id(connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()

        strategy = self._probe_strategies.get(
            conn.protocol,
            default_protocol_probe_strategies()[ConnectionProtocol.REST],
        )
        outcome = await strategy.probe(conn, self._probe_ctx)
        if outcome.error is not None:
            if outcome.persist_status_on_error:
                await self._persist_preflight_failure(conn, now=now, status=outcome.status)
            return Result.fail(outcome.error)

        updated = replace(
            conn,
            last_tested_at_utc=now,
            last_test_status=outcome.status,
            updated_at_utc=now,
        )
        save_res = await self._repo.save_connection(updated)
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        saved = save_res.unwrap()
        return Result.ok(
            ConnectionTestResultDto(
                connection=saved,
                status=outcome.status,
                detail=outcome.detail,
                tested_at_utc=now,
            )
        )
