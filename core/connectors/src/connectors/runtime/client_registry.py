"""Open-Closed ConnectorClientRegistry resolving auth-hydrated clients and parsers dynamically."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from connections.auth import ConnectionSecretLookupPort, resolve_connection_auth
from connections.domain import ConnectionStatus
from connections.ports import ConnectionRepositoryPort, JsonMessagePublisherPort
from connectors.contracts import (
    ConnectorClientPort,
    ConnectorManifest,
    ConnectorManifestRegistryPort,
    WirePayloadParserPort,
)
from connectors.runtime.context import ConnectorClientBuildContext, utc_now
from connectors.runtime.declarative_client import DeclarativeHttpConnectorClient
from connectors.runtime.headers import validate_endpoint_url_result
from delivery_ledger.ports import DeliveryExecutorPort
from entity_map.ports import GlobalEntityMapRepositoryPort
from http_client.oauth2 import OAuth2TokenManagerPort
from http_client.ports import HttpClientPort, SoapClientPort
from seedwork import DomainError, NotFoundError, Result, ValidationError, resolve_callable_ref
from sftp.ports import SftpTransferPort
from storage.ports import ClaimCheckPort


class ConnectorClientRegistry:
    """OCP runtime registry resolving auth-hydrated connector clients from stored connections."""

    def __init__(
        self,
        *,
        manifest_registry: ConnectorManifestRegistryPort,
        connection_repo: ConnectionRepositoryPort,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        soap_client: SoapClientPort | None = None,
        claim_check_router: ClaimCheckPort | None = None,
        gem_repo: GlobalEntityMapRepositoryPort | None = None,
        message_publisher: JsonMessagePublisherPort | None = None,
        sftp_transfer: SftpTransferPort | None = None,
        mtls_configured: bool = False,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._manifests = manifest_registry
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._secrets = secret_provider
        self._oauth2 = oauth2_token_manager
        self._soap = soap_client
        self._claim_check = claim_check_router
        self._gem_repo = gem_repo
        self._publisher = message_publisher
        self._sftp = sftp_transfer
        self._mtls_configured = mtls_configured
        self._clock = clock

    def manifest(self, vendor: str) -> ConnectorManifest | None:
        return self._manifests.get_manifest(vendor)

    async def for_connection(self, connection_id: str) -> Result[ConnectorClientPort, DomainError]:
        clean_id = connection_id.strip()
        if not clean_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTION_ID",
                    message="connection_id must be non-empty.",
                    remediation_hint="Provide a valid connection identifier.",
                )
            )
        connection = await self._connections.get_by_id(clean_id)
        if connection is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{clean_id}' was not found.",
                    remediation_hint="Create or verify the target connection in the Connections registry.",
                )
            )
        if connection.status is not ConnectionStatus.ACTIVE:
            return Result.fail(
                ValidationError(
                    code="CONNECTION_NOT_ACTIVE",
                    message=(
                        f"Connection '{connection.slug}' is in status '{connection.status.value}' "
                        "and cannot execute outbound operations."
                    ),
                    remediation_hint="Enable the connection before dispatching traffic.",
                )
            )
        manifest = self._manifests.get_manifest(connection.vendor)
        if manifest is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTOR_MANIFEST_NOT_FOUND",
                    message=f"No connector manifest registered for vendor '{connection.vendor}'.",
                    remediation_hint="Verify the vendor key matches a registered ConnectorManifest.",
                )
            )
        auth_res = await resolve_connection_auth(
            connection_id=connection.id,
            auth_type=connection.auth_type,
            secret_ref=connection.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())

        ctx = ConnectorClientBuildContext(
            connection=connection,
            resolved_auth=auth_res.unwrap(),
            http_client=self._http,
            delivery_executor=self._delivery,
            soap_client=self._soap,
            claim_check_router=self._claim_check,
            gem_repo=self._gem_repo,
            message_publisher=self._publisher,
            sftp_transfer=self._sftp,
            clock=self._clock,
        )
        if manifest.client_factory_ref is not None:
            factory_res = resolve_callable_ref(manifest.client_factory_ref)
            if factory_res.is_err:
                return Result.fail(factory_res.unwrap_err())
            factory = factory_res.unwrap()
            if not callable(factory):
                return Result.fail(
                    ValidationError(
                        code="INVALID_CONNECTOR_FACTORY",
                        message=f"Resolved factory '{manifest.client_factory_ref.spec}' is not callable.",
                        remediation_hint="Export a build_client(ctx) factory function.",
                    )
                )
            try:
                built = factory(ctx)
            except ValueError as exc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_CONNECTOR_CONFIGURATION",
                        message=str(exc),
                        remediation_hint="Verify the connection endpoint_url and configuration.",
                    )
                )
            if not isinstance(built, Result):
                return Result.fail(
                    ValidationError(
                        code="INVALID_CONNECTOR_FACTORY_RESULT",
                        message=(
                            f"Connector factory '{manifest.client_factory_ref.spec}' "
                            "must return Result[ConnectorClientPort, DomainError]."
                        ),
                        remediation_hint="Return Result.ok(client) or Result.fail(error) from build_client.",
                    )
                )
            return built

        if manifest.declarative_http is not None:
            url_check = validate_endpoint_url_result(ctx.connection.endpoint_url)
            if url_check.is_err:
                return Result.fail(url_check.unwrap_err())
            return Result.ok(
                DeclarativeHttpConnectorClient(
                    manifest=manifest,
                    spec=manifest.declarative_http,
                    ctx=ctx,
                )
            )

        return Result.fail(
            ValidationError(
                code="CONNECTOR_CLIENT_UNAVAILABLE",
                message=(
                    f"Connector '{manifest.vendor}' is passive or declares neither "
                    "client_factory_ref nor declarative_http."
                ),
                remediation_hint="Only active outbound connectors can be resolved as clients.",
            )
        )

    def resolve_parser(self, vendor: str) -> Result[WirePayloadParserPort, DomainError]:
        manifest = self._manifests.get_manifest(vendor)
        if manifest is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTOR_MANIFEST_NOT_FOUND",
                    message=f"No connector manifest registered for vendor '{vendor}'.",
                    remediation_hint="Verify the vendor key matches a registered ConnectorManifest.",
                )
            )
        if manifest.parser_factory_ref is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTOR_PARSER_NOT_FOUND",
                    message=f"Connector '{manifest.vendor}' does not declare a payload parser.",
                    remediation_hint="Only connectors with parser_factory_ref support stream parsing.",
                )
            )
        factory_res = resolve_callable_ref(manifest.parser_factory_ref)
        if factory_res.is_err:
            return Result.fail(factory_res.unwrap_err())
        factory = factory_res.unwrap()
        if not callable(factory):
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTOR_PARSER_FACTORY",
                    message=f"Parser factory '{manifest.parser_factory_ref.spec}' is not callable.",
                    remediation_hint="Export a build_parser() factory function.",
                )
            )
        built = factory()
        if not isinstance(built, Result):
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTOR_PARSER_RESULT",
                    message=(
                        f"Parser factory '{manifest.parser_factory_ref.spec}' "
                        "must return Result[WirePayloadParserPort, DomainError]."
                    ),
                    remediation_hint="Return Result.ok(parser) from build_parser.",
                )
            )
        return built


__all__ = ["ConnectorClientRegistry"]
