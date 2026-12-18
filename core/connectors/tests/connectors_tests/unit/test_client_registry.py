"""Zero-mock unit tests for OCP ConnectorClientRegistry dynamic auth-hydrated resolution."""

from __future__ import annotations

import pytest

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
)
from connectors import build_builtin_manifest_registry
from connectors.runtime import ConnectorClientRegistry
from seedwork import ErrorCategory

from ._http_fakes import StubHttpClient, StubSoapClient, fixed_clock, make_connection
from ._platform_fakes import (
    InMemoryConnectionRepo,
    InMemoryGemRepo,
    InMemorySftpTransfer,
    RecordingDeliveryExecutor,
    RecordingMessagePublisher,
    StubClaimCheckRouter,
    StubSecretProvider,
)


def _make_registry(
    *,
    connections: tuple[ConnectionSpec, ...] = (),
    secrets: dict[str, str] | None = None,
    mtls_configured: bool = True,
) -> ConnectorClientRegistry:
    return ConnectorClientRegistry(
        manifest_registry=build_builtin_manifest_registry(),
        connection_repo=InMemoryConnectionRepo(connections),
        http_client=StubHttpClient({}),
        delivery_executor=RecordingDeliveryExecutor(),
        secret_provider=StubSecretProvider(secrets or {"api-secret": "tok-123"}),
        soap_client=StubSoapClient(),
        claim_check_router=StubClaimCheckRouter(),
        gem_repo=InMemoryGemRepo(),
        message_publisher=RecordingMessagePublisher(),
        sftp_transfer=InMemorySftpTransfer(),
        mtls_configured=mtls_configured,
        clock=fixed_clock,
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("vendor", "protocol", "endpoint"),
    [
        ("generic_rest", ConnectionProtocol.REST, "https://partner.example.com/api"),
        ("kafka", ConnectionProtocol.KAFKA, "redpanda:9092"),
        ("sftp", ConnectionProtocol.SFTP, "sftp://files.example.com:22/drops"),
        ("sap_isu", ConnectionProtocol.REST, "https://sap.example.com/api"),
        ("oracle_ccb", ConnectionProtocol.REST, "https://ccb.example.com/api"),
        ("ibm_maximo", ConnectionProtocol.REST, "https://maximo.example.com/api"),
        ("esri_gis", ConnectionProtocol.REST, "https://esri.example.com/api"),
        ("oracle_mdm", ConnectionProtocol.REST, "https://mdm.example.com/api"),
        ("itron_ee", ConnectionProtocol.SOAP, "https://iee.example.com/soap"),
        ("itron", ConnectionProtocol.SOAP, "https://itron.example.com/soap"),
        ("landis_gyr", ConnectionProtocol.REST, "https://lg.example.com/api"),
        ("siemens", ConnectionProtocol.REST, "https://siemens.example.com/api"),
        ("sensus", ConnectionProtocol.REST, "https://sensus.example.com/api"),
        ("zonos", ConnectionProtocol.REST, "https://zonos.example.com/api"),
        ("utility_oms", ConnectionProtocol.REST, "https://oms.example.com/api"),
    ],
)
async def test_client_registry_resolves_every_active_outbound_connector(
    vendor: str,
    protocol: ConnectionProtocol,
    endpoint: str,
) -> None:
    conn = make_connection(
        connection_id=f"ig_con_{vendor}",
        slug=f"slug-{vendor.replace('_', '-')}",
        vendor=vendor,
        protocol=protocol,
        endpoint_url=endpoint,
        auth_type=ConnectionAuthType.NONE,
    )
    registry = _make_registry(connections=(conn,))
    res = await registry.for_connection(conn.id)
    assert res.is_ok
    assert res.unwrap().vendor == vendor


@pytest.mark.unit
async def test_client_registry_rejects_passive_webhook_connector() -> None:
    conn = make_connection(
        connection_id="ig_con_wh",
        slug="slug-wh",
        vendor="webhook",
        protocol=ConnectionProtocol.WEBHOOK,
        endpoint_url="https://api.example.com/ingress/demo",
        auth_type=ConnectionAuthType.NONE,
    )
    registry = _make_registry(connections=(conn,))
    res = await registry.for_connection(conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "CONNECTOR_CLIENT_UNAVAILABLE"


@pytest.mark.unit
async def test_client_registry_fails_closed_for_disabled_connection() -> None:
    conn = make_connection(
        connection_id="ig_con_off",
        slug="slug-off",
        vendor="sap_isu",
        status=ConnectionStatus.DISABLED,
    )
    registry = _make_registry(connections=(conn,))
    res = await registry.for_connection(conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "CONNECTION_NOT_ACTIVE"


@pytest.mark.unit
async def test_client_registry_fails_closed_when_mtls_missing() -> None:
    conn = make_connection(
        connection_id="ig_con_mtls",
        slug="slug-mtls",
        vendor="landis_gyr",
        auth_type=ConnectionAuthType.MTLS,
    )
    registry = _make_registry(connections=(conn,), mtls_configured=False)
    res = await registry.for_connection(conn.id)
    assert res.is_err
    assert res.unwrap_err().code == "MTLS_BUNDLE_UNAVAILABLE"


@pytest.mark.unit
async def test_client_registry_fails_closed_for_missing_connection() -> None:
    registry = _make_registry()
    res = await registry.for_connection("ig_con_missing")
    assert res.is_err
    assert res.unwrap_err().category is ErrorCategory.NOT_FOUND


@pytest.mark.unit
@pytest.mark.parametrize("vendor", ["itron", "landis_gyr", "siemens", "zonos"])
def test_client_registry_resolves_lazy_stream_parsers(vendor: str) -> None:
    registry = _make_registry()
    res = registry.resolve_parser(vendor)
    assert res.is_ok
    assert res.unwrap().vendor == vendor


@pytest.mark.unit
def test_client_registry_returns_not_found_for_connector_without_parser() -> None:
    registry = _make_registry()
    res = registry.resolve_parser("generic_rest")
    assert res.is_err
    assert res.unwrap_err().code == "CONNECTOR_PARSER_NOT_FOUND"


@pytest.mark.unit
@pytest.mark.parametrize("vendor", ["generic_rest", "sap_isu", "itron"])
async def test_client_registry_returns_validation_error_for_malformed_endpoint_url(
    vendor: str,
) -> None:
    conn = make_connection(
        connection_id=f"ig_con_bad_{vendor}",
        slug=f"slug-bad-{vendor.replace('_', '-')}",
        vendor=vendor,
        endpoint_url="ftp://invalid-scheme.example.com/api",
    )
    registry = _make_registry(connections=(conn,))
    res = await registry.for_connection(conn.id)
    assert res.is_err
    assert res.unwrap_err().category is ErrorCategory.VALIDATION
