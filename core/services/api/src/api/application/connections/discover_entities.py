"""Use case for discovering syncable entities on a utility endpoint."""

from __future__ import annotations

from api.application.connections._shared import (
    run_with_oauth2_retry,
    store_unavailable,
    translate_outbound_error,
)
from api.application.connections.responses import DiscoveredEntitySelectionDto
from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    EntityDiscoveryPort,
    resolve_connection_auth,
)
from http_client import OAuth2TokenManagerPort
from secret_store import SecretProviderPort
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError


class DiscoverConnectionEntitiesUseCase:
    """Discover syncable entities on a utility endpoint and mark already-selected ones."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        discovery_connector: EntityDiscoveryPort | None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._repo = connection_repo
        self._discovery = discovery_connector
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured

    async def execute(
        self, connection_id: str
    ) -> Result[tuple[DiscoveredEntitySelectionDto, ...], DomainError]:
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
        if conn.protocol in (
            ConnectionProtocol.KAFKA,
            ConnectionProtocol.SFTP,
            ConnectionProtocol.WEBHOOK,
        ):
            return Result.fail(
                ValidationError(
                    code="DISCOVERY_NOT_SUPPORTED",
                    message=(
                        f"Entity discovery is not supported for '{conn.protocol.value}' connections."
                    ),
                    remediation_hint=(
                        "Configure stream topics, SFTP paths, or webhook event routes directly instead."
                    ),
                )
            )
        if self._discovery is None:
            return Result.fail(
                TransientError(
                    code="DISCOVERY_CONNECTOR_UNAVAILABLE",
                    message="Entity discovery HTTP client is not configured on this runtime.",
                    remediation_hint="Wire EntityDiscoveryPort on ApiRuntime.",
                )
            )
        auth_res = await resolve_connection_auth(
            connection_id=conn.id,
            auth_type=conn.auth_type,
            secret_ref=conn.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(translate_outbound_error(auth_res.unwrap_err()))
        resolved_auth = auth_res.unwrap()
        discovery = self._discovery
        disc_res = await run_with_oauth2_retry(
            resolved_auth=resolved_auth,
            oauth2_tokens=self._oauth2_tokens,
            operation=lambda h: discovery.discover_entities(
                conn.endpoint_url, vendor=conn.vendor, headers=h
            ),
        )
        if disc_res.is_err:
            return Result.fail(translate_outbound_error(disc_res.unwrap_err()))
        existing = await self._repo.list_entities(conn.id)
        selected_names = {e.source_entity_name.lower() for e in existing}
        return Result.ok(
            tuple(
                DiscoveredEntitySelectionDto(
                    schema=schema,
                    already_selected=schema.name.lower() in selected_names,
                )
                for schema in disc_res.unwrap()
            )
        )
